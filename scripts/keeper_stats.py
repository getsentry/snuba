#!/usr/bin/env python3
"""Print ClickHouse Keeper four-letter-word stats for the CI Keeper.

Temporary harness for the slow distributed migration tests on 26.8. The
`cons` output shows, per connection, how many requests Keeper received and
how many responses it sent, so a connection with stuck responses stands out.
"""

import os
import socket

HOST = os.environ.get("KEEPER_HOST", "zookeeper")
PORT = int(os.environ.get("KEEPER_PORT", "2181"))
COMMANDS = ("mntr", "cons", "wchs")


def four_letter_word(command: str) -> str:
    with socket.create_connection((HOST, PORT), timeout=10) as sock:
        sock.sendall(command.encode())
        chunks = []
        while chunk := sock.recv(65536):
            chunks.append(chunk)
    return b"".join(chunks).decode(errors="replace")


def main() -> None:
    for command in COMMANDS:
        print(f"== keeper {command}")
        print(four_letter_word(command))


if __name__ == "__main__":
    main()
