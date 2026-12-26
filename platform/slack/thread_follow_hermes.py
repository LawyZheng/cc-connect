"""Bound text-only call through an operator-pinned Hermes named provider."""

import contextlib
import ipaddress
import json
import os
import sys
from urllib.parse import urlsplit


def deny_environment_files(event, args):
    if event != "open" or not isinstance(args[0], (str, bytes)):
        return
    path = os.fsdecode(args[0])
    if any(
        os.path.basename(item).lower().startswith(".env")
        for item in (path, os.path.realpath(path))
    ):
        raise PermissionError("dotenv access is disabled for this helper")


def unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def request_identity(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def main():
    root, profile, provider, model, expected = sys.argv[1:]
    sys.addaudithook(deny_environment_files)
    os.environ["HERMES_HOME"] = profile
    sys.path.insert(0, root)
    endpoint = urlsplit(expected)
    if (
        endpoint.scheme not in ("http", "https")
        or not ipaddress.ip_address(endpoint.hostname).is_loopback
        or endpoint.username is not None
        or endpoint.query or endpoint.fragment
    ):
        raise ValueError("expected pinned numeric loopback")
    with contextlib.redirect_stdout(sys.stderr):
        # Hermes may replace this process while selecting dependencies. The
        # replacement must inherit stdin before this helper reads the frame.
        import hermes_bootstrap
        import httpx
        from openai import OpenAI
        from agent.auxiliary_client import resolve_provider_client

        request = json.load(sys.stdin, object_pairs_hook=unique_keys)
        if set(request) != {"model", "messages", "max_tokens"} or request["model"] != model or (
            type(request["max_tokens"]) is not int or request["max_tokens"] != 1200
        ):
            raise ValueError("invalid request")
        messages = request["messages"]
        if [m.get("role") for m in messages] != ["system", "user"] or any(
            set(m) != {"role", "content"} or not isinstance(m["content"], str) for m in messages
        ):
            raise ValueError("invalid messages")
        client, resolved_model = resolve_provider_client(provider, model=model)
        if (
            type(client) is not OpenAI
            or resolved_model != model
            or str(client.base_url).rstrip("/") != expected.rstrip("/")
        ):
            raise ValueError("provider binding mismatch")
        body = dict(model=model, messages=messages, stream=False, max_tokens=request["max_tokens"])
        identity = request_identity(body)
        destination = expected.rstrip("/") + "/chat/completions"

        class PinnedTransport(httpx.HTTPTransport):
            sent = False

            def handle_request(self, outgoing):
                if (
                    self.sent or outgoing.method != "POST" or str(outgoing.url) != destination
                    or request_identity(json.loads(outgoing.read(), object_pairs_hook=unique_keys)) != identity
                ):
                    raise ValueError("completion transport request mismatch")
                self.sent = True
                return super().handle_request(outgoing)

        guard = PinnedTransport(retries=0, trust_env=False)
        timeout = httpx.Timeout(30.0, connect=3.0)
        with httpx.Client(transport=guard, follow_redirects=False, trust_env=False, timeout=timeout) as transport:
            bound = client.with_options(http_client=transport, max_retries=0, timeout=timeout)
            result = bound.chat.completions.create(**body, timeout=timeout)
        if not guard.sent:
            raise ValueError("completion transport did not issue the guarded request")
        if result.model != model or len(result.choices) != 1:
            raise ValueError("invalid choice count")
        choice = result.choices[0]
        message = choice.message
        if (
            choice.finish_reason != "stop"
            or message.role != "assistant"
            or not isinstance(message.content, str)
            or message.tool_calls
            or message.function_call
            or getattr(message, "refusal", None)
        ):
            raise ValueError("expected completed text")
    json.dump(
        {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": message.content}}]},
        sys.stdout,
    )


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit(1)
