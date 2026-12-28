"""Webhook tests for Zenaura Dispatch /return forwarding.

All Telegram and Hugging Face calls are mocked. These tests never send real
Telegram messages or call live Flipkart APIs.
"""
import os
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

os.environ.setdefault('TELEGRAM_TOKEN', 'test-token-not-real')

import app as ops  # noqa: E402


DISPATCH_CHAT_ID = -1005826629552
OTHER_GROUP_ID = -1001111111111
OWNER_CHAT_ID = ops.TELEGRAM_OWNER
HF_URL = 'https://zenauramagic-ops.example/api/telegram/webhook'
HF_SECRET = 'test-webhook-secret'


def _human_from(user_id=42):
    return {'id': user_id, 'is_bot': False, 'first_name': 'Ops'}


def _bot_from():
    return {'id': 99, 'is_bot': True, 'first_name': 'SomeBot'}


def _group_message(text, chat_id=DISPATCH_CHAT_ID, sender=None, extra=None):
    msg = {
        'message_id': 7,
        'from': sender if sender is not None else _human_from(),
        'chat': {'id': chat_id, 'type': 'supergroup', 'title': 'Zenaura Dispatch'},
        'text': text,
        'date': 1700000000,
    }
    if extra:
        msg.update(extra)
    return msg


def _update(message=None, edited=None, update_id=1001):
    payload = {'update_id': update_id}
    if message is not None:
        payload['message'] = message
    if edited is not None:
        payload['edited_message'] = edited
    return payload


class ImmediateThread:
    """Run the target inline so assertions can inspect mocked HTTP calls."""

    def __init__(self, target=None, daemon=None, args=(), kwargs=None):
        self._target = target
        self._args = args
        self._kwargs = kwargs or {}

    def start(self):
        if self._target:
            self._target(*self._args, **self._kwargs)


class TelegramReturnForwardTests(unittest.TestCase):
    def setUp(self):
        self.client = ops.app.test_client()
        self.url_patch = patch.object(ops, 'ZENAURA_WEBHOOK_URL', HF_URL)
        self.secret_patch = patch.object(ops, 'ZENAURA_WEBHOOK_SECRET', HF_SECRET)
        self.url_patch.start()
        self.secret_patch.start()
        self.addCleanup(self.url_patch.stop)
        self.addCleanup(self.secret_patch.stop)

    def _post(self, payload):
        return self.client.post('/telegram-webhook', json=payload)

    def _ok_response(self, status=200):
        resp = MagicMock()
        resp.status_code = status
        return resp

    def test_return_in_dispatch_group_is_forwarded_with_original_update(self):
        update = _update(_group_message('/return'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response()) as post, \
             patch.object(ops, '_tg_send_message') as send:
            rv = self._post(update)

        self.assertEqual(rv.status_code, 200)
        self.assertEqual(rv.get_json(), {'ok': True})
        post.assert_called_once()
        args, kwargs = post.call_args
        self.assertEqual(args[0], HF_URL)
        self.assertEqual(kwargs['json'], update)
        self.assertEqual(
            kwargs['headers']['X-Telegram-Bot-Api-Secret-Token'], HF_SECRET)
        send.assert_not_called()

    def test_return_is_case_insensitive_and_stripped(self):
        update = _update(_group_message('  /ReTuRn  '))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response()) as post, \
             patch.object(ops, '_tg_send_message'):
            self._post(update)
        post.assert_called_once()
        self.assertEqual(post.call_args.kwargs['json'], update)

    def test_return_addressed_to_this_bot_is_forwarded(self):
        update = _update(_group_message('/return@zmagic2_bot'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response()) as post, \
             patch.object(ops, '_tg_send_message'):
            self._post(update)
        post.assert_called_once()

    def test_return_addressed_to_this_bot_is_case_insensitive(self):
        update = _update(_group_message('/RETURN@ZMAGIC2_BOT'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response()) as post, \
             patch.object(ops, '_tg_send_message'):
            self._post(update)
        post.assert_called_once()

    def test_return_addressed_to_another_bot_is_not_forwarded(self):
        update = _update(_group_message('/return@other_bot'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post, \
             patch.object(ops, '_tg_send_message') as send:
            rv = self._post(update)
        self.assertEqual(rv.get_json(), {'ok': True})
        post.assert_not_called()
        send.assert_not_called()

    def test_other_group_text_is_not_forwarded(self):
        update = _update(_group_message('please check this label'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post, \
             patch.object(ops, '_tg_send_message') as send:
            self._post(update)
        post.assert_not_called()
        send.assert_not_called()

    def test_return_with_extra_text_is_not_forwarded(self):
        update = _update(_group_message('/return now'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post:
            self._post(update)
        post.assert_not_called()

    def test_other_group_return_is_not_forwarded(self):
        update = _update(_group_message('/return', chat_id=OTHER_GROUP_ID))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post, \
             patch.object(ops, '_tg_send_message') as send:
            self._post(update)
        post.assert_not_called()
        send.assert_not_called()

    def test_private_chat_return_is_not_forwarded(self):
        msg = {
            'message_id': 3,
            'from': _human_from(OWNER_CHAT_ID),
            'chat': {'id': OWNER_CHAT_ID, 'type': 'private'},
            'text': '/return',
        }
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post, \
             patch.object(ops, '_tg_send_message') as send:
            self._post(_update(msg))
        post.assert_not_called()
        # Owner private commands still run; /return is unknown to this bot.
        send.assert_called()
        self.assertEqual(send.call_args[0][0], OWNER_CHAT_ID)

    def test_edited_return_is_not_forwarded(self):
        update = _update(edited=_group_message('/return'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post, \
             patch.object(ops, '_tg_send_message') as send:
            self._post(update)
        post.assert_not_called()
        send.assert_not_called()

    def test_bot_sender_return_is_not_forwarded(self):
        update = _update(_group_message('/return', sender=_bot_from()))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post, \
             patch.object(ops, '_tg_send_message') as send:
            self._post(update)
        post.assert_not_called()
        send.assert_not_called()

    def test_missing_sender_return_is_not_forwarded(self):
        msg = _group_message('/return')
        del msg['from']
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post:
            self._post(_update(msg))
        post.assert_not_called()

    def test_forward_retries_once_after_server_error(self):
        update = _update(_group_message('/return'))
        responses = [self._ok_response(502), self._ok_response(200)]
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', side_effect=responses) as post, \
             patch.object(ops, '_tg_send_message') as send:
            rv = self._post(update)
        self.assertEqual(rv.get_json(), {'ok': True})
        self.assertEqual(post.call_count, 2)
        send.assert_not_called()

    def test_forward_failure_replies_in_the_same_group(self):
        update = _update(_group_message('/return'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response(503)) as post, \
             patch.object(ops, '_tg_send_message') as send:
            rv = self._post(update)

        self.assertEqual(rv.status_code, 200)
        self.assertEqual(rv.get_json(), {'ok': True})
        self.assertEqual(post.call_count, 2)
        send.assert_called_once_with(DISPATCH_CHAT_ID, ops.ZENAURA_RETURN_FAIL_TEXT)

    def test_forward_exception_replies_and_does_not_break_webhook(self):
        update = _update(_group_message('/return'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', side_effect=RuntimeError('space down')), \
             patch.object(ops, '_tg_send_message') as send:
            rv = self._post(update)

        self.assertEqual(rv.status_code, 200)
        self.assertEqual(rv.get_json(), {'ok': True})
        send.assert_called_once_with(DISPATCH_CHAT_ID, ops.ZENAURA_RETURN_FAIL_TEXT)

    def test_missing_forward_config_replies_without_calling_hf(self):
        update = _update(_group_message('/return'))
        with patch.object(ops, 'ZENAURA_WEBHOOK_URL', ''), \
             patch.object(ops, 'ZENAURA_WEBHOOK_SECRET', ''), \
             patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post, \
             patch.object(ops, '_tg_send_message') as send:
            rv = self._post(update)
        self.assertEqual(rv.get_json(), {'ok': True})
        post.assert_not_called()
        send.assert_called_once_with(DISPATCH_CHAT_ID, ops.ZENAURA_RETURN_FAIL_TEXT)

    def test_client_error_from_space_is_treated_as_failure(self):
        update = _update(_group_message('/return'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response(403)) as post, \
             patch.object(ops, '_tg_send_message') as send:
            self._post(update)
        post.assert_called_once()
        send.assert_called_once_with(DISPATCH_CHAT_ID, ops.ZENAURA_RETURN_FAIL_TEXT)

    def test_webhook_returns_before_slow_forward_finishes(self):
        started = threading.Event()
        release = threading.Event()

        def slow_post(*_args, **_kwargs):
            started.set()
            release.wait(timeout=2)
            return self._ok_response()

        update = _update(_group_message('/return'))
        with patch('requests.post', side_effect=slow_post), \
             patch.object(ops, '_tg_send_message'):
            t0 = time.monotonic()
            rv = self._post(update)
            elapsed = time.monotonic() - t0
            self.assertTrue(started.wait(timeout=1))
            self.assertLess(elapsed, 0.5)
            self.assertEqual(rv.get_json(), {'ok': True})
            release.set()

    def test_owner_start_command_still_handled(self):
        msg = {
            'message_id': 1,
            'from': _human_from(OWNER_CHAT_ID),
            'chat': {'id': OWNER_CHAT_ID, 'type': 'private'},
            'text': '/start',
        }
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post, \
             patch.object(ops, '_tg_send_message') as send:
            rv = self._post(_update(msg))
        self.assertEqual(rv.get_json(), {'ok': True})
        post.assert_not_called()
        send.assert_called()
        self.assertEqual(send.call_args[0][0], OWNER_CHAT_ID)
        self.assertIn('Flipkart Ops Bot', send.call_args[0][1])

    def test_photo_forwarding_still_runs_and_ignores_plain_text(self):
        photo_msg = {
            'message_id': 8,
            'from': _human_from(),
            'chat': {'id': DISPATCH_CHAT_ID, 'type': 'supergroup'},
            'photo': [{'file_id': 'abc', 'width': 10, 'height': 10}],
        }
        photo_update = _update(photo_msg, update_id=55)
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response()) as post, \
             patch.object(ops, '_tg_send_message'):
            self._post(photo_update)
        post.assert_called_once()
        self.assertEqual(
            post.call_args.kwargs['json'],
            {'update_id': 55, 'message': photo_msg},
        )
        self.assertEqual(
            post.call_args.kwargs['headers']['X-Telegram-Bot-Api-Secret-Token'],
            HF_SECRET,
        )

        text_update = _update(_group_message('hello'))
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post2:
            self._post(text_update)
        post2.assert_not_called()

    def test_image_document_still_forwarded(self):
        doc_msg = {
            'message_id': 9,
            'from': _human_from(),
            'chat': {'id': DISPATCH_CHAT_ID, 'type': 'supergroup'},
            'document': {'file_id': 'img', 'mime_type': 'image/jpeg'},
        }
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response()) as post:
            self._post(_update(doc_msg, update_id=56))
        post.assert_called_once()

    def test_pdf_document_is_not_forwarded(self):
        doc_msg = {
            'message_id': 10,
            'from': _human_from(),
            'chat': {'id': DISPATCH_CHAT_ID, 'type': 'supergroup'},
            'document': {'file_id': 'pdf', 'mime_type': 'application/pdf'},
        }
        with patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post') as post:
            self._post(_update(doc_msg))
        post.assert_not_called()

    def test_webhook_registration_helper_is_unchanged_and_not_called_by_webhook(self):
        with patch.object(ops, '_register_telegram_webhook') as register, \
             patch.object(ops.threading, 'Thread', ImmediateThread), \
             patch('requests.post', return_value=self._ok_response()), \
             patch.object(ops, '_tg_send_message'):
            self._post(_update(_group_message('/return')))
        register.assert_not_called()


if __name__ == '__main__':
    unittest.main()
