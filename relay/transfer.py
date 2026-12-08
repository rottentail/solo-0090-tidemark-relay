from time import sleep
from urllib.parse import quote

from .medium import open_seal
from .window import select_window


def transfer(relay, handler, seal, query):
    window = select_window(query, seal.size)
    channel = query.get('channel', 'beam')
    with open_seal(relay.catalog, seal) as medium:
        medium.seek(window.start)
        lease = relay.control.admit(channel, seal, window)
        profile = lease.profile
        outcome = 'io_error'
        try:
            headers = {**window.headers(), 'X-Tide-Generation': str(lease.revision.generation),
                       'X-Tide-Stream': str(lease.serial), 'X-Tide-Profile': quote(profile.name),
                       'X-Tide-Profile-Source': lease.profile_source, 'ETag': f'"{seal.sha256}"'}
            handler.reply(206 if window.partial else 200, 'application/octet-stream', headers)
            remaining = lease.expected
            while remaining:
                try:
                    block = medium.read(min(profile.chunk_bytes, remaining))
                except OSError:
                    break
                if not block:
                    break
                handler.wfile.write(block)
                relay.control.progress(lease, len(block))
                remaining -= len(block)
                if remaining and profile.pause_ms:
                    sleep(profile.pause_ms / 1000)
            if not remaining:
                outcome = 'complete'
        except OSError:
            outcome = 'client_gone'
        finally:
            relay.control.finish(lease, outcome)
