"""whisper-server keeps the model loaded between transmissions. It is an
optimisation, never a dependency: these tests pin that the server path keeps
transcribe_chunk's contract (text, "" for nothing said, None for whisper
failing), and that a server being down costs a fallback to whisper-cli, not
the transmission.
"""

import io
import socket
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import scanner_transcribe_gpu as stg


class Response(io.BytesIO):
    """Stands in for what urlopen returns."""

    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def answering(body=b"", raises=None):
    def fake_urlopen(req, timeout=None):
        if raises is not None:
            raise raises
        return Response(body)
    return fake_urlopen


class ServerContract(unittest.TestCase):
    def transcribe(self, **kwargs):
        errors = []
        with mock.patch.object(stg.urllib.request, "urlopen", answering(**kwargs)):
            text = stg.transcribe_chunk_server(
                "http://127.0.0.1:1/inference", b"RIFF",
                on_error=lambda k, d: errors.append(k))
        return text, errors

    def test_a_transcript_comes_back_as_text(self):
        text, errors = self.transcribe(body=b" engine three responding\n")
        self.assertEqual(text, "engine three responding")
        self.assertEqual(errors, [])

    def test_segments_are_cleaned_like_whisper_cli_output(self):
        text, _ = self.transcribe(body=b" Engine 3 [static]\n (beep) copy that\n")
        self.assertEqual(text, "Engine 3 copy that")

    def test_nothing_transcribable_is_empty_string_not_none(self):
        stg.HALLUCINATIONS.add("Thank you.")
        try:
            text, _ = self.transcribe(body=b"Thank you.\n")
        finally:
            stg.HALLUCINATIONS.discard("Thank you.")
        self.assertEqual(text, "")

    def test_a_server_error_is_none(self):
        """The server answered and whisper failed: the clip is worth keeping."""
        err = urllib.error.HTTPError("u", 500, "err", {}, io.BytesIO(b'{"error":"x"}'))
        text, errors = self.transcribe(raises=err)
        self.assertIsNone(text)
        self.assertEqual(errors, ["whisper_exit"])

    def test_a_timeout_is_none(self):
        text, errors = self.transcribe(raises=socket.timeout("timed out"))
        self.assertIsNone(text)
        self.assertEqual(errors, ["whisper_timeout"])

    def test_a_timeout_wrapped_by_urllib_is_none(self):
        text, errors = self.transcribe(raises=urllib.error.URLError(socket.timeout("timed out")))
        self.assertIsNone(text)
        self.assertEqual(errors, ["whisper_timeout"])

    def test_nothing_listening_raises_rather_than_failing_the_audio(self):
        refused = urllib.error.URLError(ConnectionRefusedError(61, "Connection refused"))
        with self.assertRaises(stg.WhisperServerUnreachable):
            self.transcribe(raises=refused)


class Fallback(unittest.TestCase):
    def server(self, alive=True):
        s = stg.WhisperServer("whisper-server", "whisper-cli", "model.bin")
        s.proc = mock.Mock()
        s.proc.poll.return_value = None if alive else 1
        s.ready = alive
        s.last_start = float("inf") if not alive else 0.0  # no restart attempt
        return s

    def test_a_ready_server_does_the_work(self):
        s = self.server()
        with mock.patch.object(stg, "transcribe_chunk_server", return_value="copy") as srv, \
             mock.patch.object(stg, "transcribe_chunk") as cli:
            self.assertEqual(s.transcribe(b"RIFF"), "copy")
        srv.assert_called_once()
        cli.assert_not_called()

    def test_an_unreachable_server_falls_back_to_whisper_cli(self):
        s = self.server()
        with mock.patch.object(stg, "transcribe_chunk_server",
                               side_effect=stg.WhisperServerUnreachable("refused")), \
             mock.patch.object(stg, "transcribe_chunk", return_value="copy") as cli:
            self.assertEqual(s.transcribe(b"RIFF"), "copy")
        cli.assert_called_once()
        self.assertEqual(s.fallbacks, 1)
        self.assertFalse(s.ready)

    def test_a_dead_server_falls_back_without_trying_it(self):
        s = self.server(alive=False)
        with mock.patch.object(stg, "transcribe_chunk_server") as srv, \
             mock.patch.object(stg, "transcribe_chunk", return_value="copy"):
            self.assertEqual(s.transcribe(b"RIFF"), "copy")
        srv.assert_not_called()

    def test_whisper_failing_on_the_audio_is_not_retried_on_whisper_cli(self):
        """A 500 is whisper failing on this audio; running it again on the CLI
        would double the time spent on a transmission that fails either way."""
        s = self.server()
        errors = []

        def failing(*args, on_error=None, **kwargs):
            on_error("whisper_exit", "HTTP 500")
            return None

        with mock.patch.object(stg, "transcribe_chunk_server", failing), \
             mock.patch.object(stg, "transcribe_chunk") as cli:
            self.assertIsNone(s.transcribe(b"RIFF", on_error=lambda k, d: errors.append(k)))
        cli.assert_not_called()
        self.assertEqual(errors, ["whisper_exit"])

    def test_a_timed_out_server_is_restarted(self):
        """It transcribes under one lock, so a wedged request stalls every
        one after it."""
        s = self.server()

        def timing_out(*args, on_error=None, **kwargs):
            on_error("whisper_timeout", "60s")
            return None

        with mock.patch.object(stg, "transcribe_chunk_server", timing_out), \
             mock.patch.object(s, "start") as start:
            self.assertIsNone(s.transcribe(b"RIFF"))
        start.assert_called_once()

    def test_a_server_that_will_not_start_is_not_respawned_per_transmission(self):
        s = self.server(alive=False)
        s.last_start = stg.time.monotonic()
        with mock.patch.object(s, "start") as start, \
             mock.patch.object(stg, "transcribe_chunk", return_value=""):
            s.transcribe(b"RIFF")
            s.transcribe(b"RIFF")
        start.assert_not_called()


class DegenerateRetry(unittest.TestCase):
    """Beam search sometimes turns clear speech into "... ... ...", which
    whisper.cpp's own fallback lets through when it is under 32 tokens."""

    DOTS = "... ... ... ... ... ... ... ..."

    def run_with(self, outputs):
        beams = []

        def run(beam):
            beams.append(beam)
            return outputs[len(beams) - 1]
        return stg.transcribe_with_retry(run, beam_size=3, retry_beams=(5, 1)), beams

    def test_real_text_is_not_retried(self):
        self.assertEqual(self.run_with(["Engine 3 copy"]), ("Engine 3 copy", [3]))

    def test_silence_and_failure_are_not_retried(self):
        self.assertEqual(self.run_with([""]), ("", [3]))
        self.assertEqual(self.run_with([None]), (None, [3]))

    def test_dots_are_retried_at_a_wider_beam(self):
        self.assertEqual(self.run_with([self.DOTS, "False alarm, copy"]),
                         ("False alarm, copy", [3, 5]))

    def test_greedy_is_tried_when_the_wider_beam_also_degenerates(self):
        self.assertEqual(self.run_with([self.DOTS, self.DOTS, "Copy that"]),
                         ("Copy that", [3, 5, 1]))

    def test_all_retries_degenerate_keeps_the_original_not_silence(self):
        # "" would delete a clip that has speech in it.
        self.assertEqual(self.run_with([self.DOTS, "...", "-"]),
                         (self.DOTS, [3, 5, 1]))

    def test_a_retry_hearing_silence_does_not_win(self):
        self.assertEqual(self.run_with([self.DOTS, "", "Copy"]),
                         ("Copy", [3, 5, 1]))

    def test_whisper_failing_on_a_retry_stops_retrying(self):
        self.assertEqual(self.run_with([self.DOTS, None]), (self.DOTS, [3, 5]))

    def test_the_configured_beam_is_not_retried_twice(self):
        beams = []

        def run(beam):
            beams.append(beam)
            return self.DOTS if beam == 5 else "Copy"
        self.assertEqual(stg.transcribe_with_retry(run, beam_size=5, retry_beams=(5, 1)),
                         "Copy")
        self.assertEqual(beams, [5, 1])

    def test_degenerate_means_no_letters_or_digits(self):
        self.assertTrue(stg.is_degenerate("... ... ..."))
        self.assertTrue(stg.is_degenerate("- - !"))
        self.assertFalse(stg.is_degenerate(""))
        self.assertFalse(stg.is_degenerate(None))
        self.assertFalse(stg.is_degenerate("... 10-4 ..."))


if __name__ == "__main__":
    unittest.main()
