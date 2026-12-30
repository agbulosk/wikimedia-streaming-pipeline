"""Entry point script for the source to raw part of the streaming pipeline."""

import json
import logging

from requests_sse import EventSource

from wikistream.constants import CONSTANTS

log = logging.getLogger(__name__)


def main() -> None:
    """Main function for reading the wikimedia recent change API.

    :return: None.

    """
    # requests-sse deep-copies and edits its headers, so pass a plain dict copy.
    with EventSource(CONSTANTS.url, headers=dict(CONSTANTS.headers)) as stream:
        for event in stream:
            if event.type == "message":
                try:
                    change = json.loads(event.data)
                except ValueError:
                    pass
                else:
                    # discard canary events
                    if change["meta"]["domain"] == "canary":
                        continue
                    log.info(f"{change['user']} edited {change['title']}")
