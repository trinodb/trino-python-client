import json
import re
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from typing import Union
from urllib.parse import quote
from urllib.parse import quote_plus

from sqlalchemy import exc

from trino import constants
from trino.dbapi import _parse_host


def _rfc_1738_quote(text):
    return re.sub(r"[:@/]", lambda m: "%%%X" % ord(m.group(0)), text)


def _assert_valid_host(host: str) -> None:
    """Require a hostname on its own and reject a scheme or port.

    Stricter than `trino.dbapi._parse_host`. The caller builds a URL that
    already has its own scheme and port so a scheme or port here has nowhere
    to go. An IPv6 literal must be bracketed as that URL needs the brackets.
    """
    try:
        scheme, _, port = _parse_host(host)
        invalid = scheme is not None or port is not None or (":" in host and not host.startswith("["))
    except ValueError:
        invalid = True
    if invalid:
        raise exc.ArgumentError(
            f"host must be a hostname only, without a scheme, port, path, or credentials. Got {host!r}. "
            "For example, use 'example.com' instead of 'https://example.com' and pass the port via the "
            "'port' argument."
        )


def _assert_no_slash(name: str, value: str) -> None:
    # A %2F in the URL is decoded before the dialect splits catalog and schema on '/'
    if "/" in value:
        raise exc.ArgumentError(
            f"{name} must not contain '/'. Got {value!r}. Pass it in connect_args instead, "
            f"e.g. create_engine(url, connect_args={{'{name}': {value!r}}})."
        )


def _url(
    host: str,
    port: Optional[int] = constants.DEFAULT_PORT,
    user: Optional[str] = None,
    password: Optional[str] = None,
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
    source: Optional[str] = "trino-sqlalchemy",
    session_properties: Dict[str, str] = None,
    http_headers: Dict[str, Union[str, int]] = None,
    extra_credential: Optional[List[Tuple[str, str]]] = None,
    client_tags: Optional[List[str]] = None,
    legacy_primitive_types: Optional[bool] = None,
    legacy_prepared_statements: Optional[bool] = None,
    access_token: Optional[str] = None,
    cert: Optional[str] = None,
    key: Optional[str] = None,
    verify: Optional[bool] = None,
    roles: Optional[Dict[str, str]] = None,
    allow_insecure_auth: Optional[bool] = None,
) -> str:
    """
    Composes a SQLAlchemy connection string from the given database connection
    parameters.
    Parameters containing special characters (e.g., '@', '%') need to be encoded to be parsed correctly.
    """

    trino_url = "trino://"

    if user is not None:
        trino_url += _rfc_1738_quote(user)

    if password is not None:
        if user is None:
            raise exc.ArgumentError("user must be specified when specifying a password.")
        trino_url += f":{_rfc_1738_quote(password)}"

    if user is not None:
        trino_url += "@"

    if not host:
        raise exc.ArgumentError("host must be specified.")

    _assert_valid_host(host)

    trino_url += host

    if not port:
        raise exc.ArgumentError("port must be specified.")

    trino_url += f":{port}/"

    if catalog is not None:
        _assert_no_slash("catalog", catalog)
        trino_url += quote(catalog, safe="")

    if schema is not None:
        if catalog is None:
            raise exc.ArgumentError("catalog must be specified when specifying a default schema.")
        _assert_no_slash("schema", schema)
        trino_url += "/" + quote(schema, safe="")

    assert source
    trino_url += f"?source={quote_plus(source)}"

    if session_properties is not None:
        trino_url += f"&session_properties={quote_plus(json.dumps(session_properties))}"

    if http_headers is not None:
        trino_url += f"&http_headers={quote_plus(json.dumps(http_headers))}"

    if extra_credential is not None:
        # repr is used here as json.dumps converts tuples into arrays
        trino_url += f"&extra_credential={quote_plus(json.dumps(extra_credential))}"

    if client_tags is not None:
        trino_url += f"&client_tags={quote_plus(json.dumps(client_tags))}"

    if legacy_primitive_types is not None:
        trino_url += f"&legacy_primitive_types={json.dumps(legacy_primitive_types)}"

    if legacy_prepared_statements is not None:
        trino_url += f"&legacy_prepared_statements={json.dumps(legacy_prepared_statements)}"

    if access_token is not None:
        trino_url += f"&access_token={quote_plus(access_token)}"

    if cert is not None:
        trino_url += f"&cert={quote_plus(cert)}"

    if key is not None:
        trino_url += f"&key={quote_plus(key)}"

    if verify is not None:
        trino_url += f"&verify={json.dumps(verify)}"

    if roles is not None:
        trino_url += f"&roles={quote_plus(json.dumps(roles))}"

    if allow_insecure_auth is not None:
        trino_url += f"&allow_insecure_auth={json.dumps(allow_insecure_auth)}"

    return trino_url
