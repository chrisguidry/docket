"""Issue a Redis server certificate for the operator commands."""

from pathlib import Path

from .implementations import run


async def issue_certificate(directory: Path) -> None:
    directory.mkdir()
    ca = str(directory / "ca.pem")
    ca_key = str(directory.parent / "ca.key")
    request = str(directory.parent / "server.csr")
    key = directory / "server.key"
    # Only Redis's server credentials go in the directory mounted in Docker.
    generate = ["openssl", "req", "-newkey", "rsa:2048", "-nodes"]
    await run(
        *generate,
        "-x509",
        "-days",
        "1",
        "-subj",
        "/CN=Docket test CA",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
        ca_key,
        "-out",
        ca,
    )
    await run(
        *generate,
        "-subj",
        "/CN=localhost",
        "-keyout",
        str(key),
        "-out",
        request,
    )
    extensions = directory.parent / "server.ext"
    extensions.write_text("subjectAltName=IP:127.0.0.1\n")
    await run(
        "openssl",
        "x509",
        "-req",
        "-in",
        request,
        "-CA",
        ca,
        "-CAkey",
        ca_key,
        "-CAcreateserial",
        "-days",
        "1",
        "-extfile",
        str(extensions),
        "-out",
        str(directory / "server.pem"),
    )
    # The container runs as redis, and the driver's temporary directory is
    # accessible only to the user that started it.
    key.chmod(0o644)
