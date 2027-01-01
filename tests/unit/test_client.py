# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import base64
import json
import math
import threading
import time
import urllib
import uuid
import warnings
from datetime import datetime
from datetime import timezone
from typing import Dict
from typing import Optional
from unittest import mock
from unittest import TestCase
from urllib.parse import urlparse
from zoneinfo import ZoneInfoNotFoundError

import httpretty
import keyring
import pytest
import requests
from httpretty import httprettified
from tzlocal import get_localzone_name  # type: ignore

import trino.exceptions
from tests.unit.oauth_test_utils import _get_token_requests
from tests.unit.oauth_test_utils import _post_statement_requests
from tests.unit.oauth_test_utils import GetTokenCallback
from tests.unit.oauth_test_utils import MultithreadedTokenServer
from tests.unit.oauth_test_utils import PostStatementCallback
from tests.unit.oauth_test_utils import REDIRECT_RESOURCE
from tests.unit.oauth_test_utils import RedirectHandler
from tests.unit.oauth_test_utils import RedirectHandlerWithException
from tests.unit.oauth_test_utils import SERVER_ADDRESS
from tests.unit.oauth_test_utils import TOKEN_RESOURCE
from trino import __version__
from trino import constants
from trino.auth import _OAuth2KeyRingTokenCache
from trino.auth import _OAuth2TokenBearer
from trino.client import _DelayExponential
from trino.client import _Heartbeat
from trino.client import _parse_retry_after_header
from trino.client import _retry_with
from trino.client import _RetryWithExponentialBackoff
from trino.client import ClientSession
from trino.client import CompressedQueryDataDecoderFactory
from trino.client import port_for_scheme
from trino.client import scheme_for_port
from trino.client import TrinoQuery
from trino.client import TrinoRequest
from trino.client import TrinoResult

try:
    from requests_kerberos.exceptions import KerberosExchangeError
    from trino.auth import KerberosAuthentication
except ImportError:
    KerberosAuthentication = None
    KerberosExchangeError = None

try:
    from requests_gssapi.exceptions import SPNEGOExchangeError
    from trino.auth import GSSAPIAuthentication
except ImportError:
    GSSAPIAuthentication = None
    SPNEGOExchangeError = None

requires_kerberos = pytest.mark.skipif(
    KerberosAuthentication is None,
    reason="requests_kerberos is not installed",
)
requires_gssapi = pytest.mark.skipif(
    GSSAPIAuthentication is None,
    reason="gssapi is not available (CPython-only)",
)


@mock.patch("trino.client.TrinoRequest.http")
def test_trino_initial_request(mock_requests, sample_post_response_data):
    mock_requests.Response.return_value.text = json.dumps(sample_post_response_data)
    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 200
    status = req.process(http_resp)

    assert status.next_uri == sample_post_response_data["nextUri"]
    assert status.id == sample_post_response_data["id"]


def test_request_headers(mock_get_and_post):
    get, post = mock_get_and_post

    catalog = "test_catalog"
    schema = "test_schema"
    user = "test_user"
    authorization_user = "test_authorization_user"
    source = "test_source"
    timezone = "Europe/Brussels"
    accept_encoding_header = "accept-encoding"
    accept_encoding_value = "identity,deflate,gzip"
    client_info_header = constants.HEADER_CLIENT_INFO
    client_info_value = "some_client_info"
    encoding = "json+zstd"

    with pytest.deprecated_call():
        req = TrinoRequest(
            host="coordinator",
            port=8080,
            client_session=ClientSession(
                user=user,
                authorization_user=authorization_user,
                source=source,
                catalog=catalog,
                schema=schema,
                timezone=timezone,
                encoding=encoding,
                headers={
                    accept_encoding_header: accept_encoding_value,
                    client_info_header: client_info_value,
                },
                roles={
                    "hive": "ALL",
                    "system": "analyst",
                    "catalog1": "NONE",
                    # ensure backwards compatibility
                    "catalog2": "ROLE{catalog2_role}",
                }
            ),
            http_scheme="http",
        )

    def assert_headers(headers):
        assert headers[constants.HEADER_CATALOG] == catalog
        assert headers[constants.HEADER_SCHEMA] == schema
        assert headers[constants.HEADER_SOURCE] == source
        assert headers[constants.HEADER_ORIGINAL_USER] == user
        assert headers[constants.HEADER_USER] == authorization_user
        assert headers[constants.HEADER_SESSION] == ""
        assert headers[constants.HEADER_TRANSACTION] is None
        assert headers[constants.HEADER_TIMEZONE] == timezone
        assert headers[constants.HEADER_CLIENT_CAPABILITIES] == constants.CLIENT_CAPABILITIES
        assert headers[accept_encoding_header] == accept_encoding_value
        assert headers[client_info_header] == client_info_value
        assert headers[constants.HEADER_ROLE] == (
            "hive=ALL,"
            "system=" + urllib.parse.quote("ROLE{analyst}") + ","
            "catalog1=NONE,"
            "catalog2=" + urllib.parse.quote("ROLE{catalog2_role}")
        )
        assert headers["User-Agent"] == f"{constants.CLIENT_NAME}/{__version__}"
        assert headers[constants.HEADER_ENCODING] == encoding
        assert len(headers.keys()) == 14

    req.post("URL")
    _, post_kwargs = post.call_args
    post_headers = post_kwargs["headers"]
    assert post_headers[constants.HEADER_CONTENT_TYPE] == constants.CONTENT_TYPE_TEXT_UTF8
    # Content-Type is specific to POST requests. Strip it before reusing the
    # shared assertions (which count the common headers present on both).
    del post_headers[constants.HEADER_CONTENT_TYPE]
    assert_headers(post_headers)

    req.get("URL")
    _, get_kwargs = get.call_args
    get_headers = get_kwargs["headers"]
    assert constants.HEADER_CONTENT_TYPE not in get_headers
    assert_headers(get_headers)


def test_post_sets_content_type_charset(mock_get_and_post):
    _, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    req.post("SELECT 1")
    _, post_kwargs = post.call_args
    assert post_kwargs["headers"][constants.HEADER_CONTENT_TYPE] == constants.CONTENT_TYPE_TEXT_UTF8


def test_post_content_type_can_be_overridden(mock_get_and_post):
    _, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    req.post("SELECT 1", additional_http_headers={constants.HEADER_CONTENT_TYPE: "application/xyz"})
    _, post_kwargs = post.call_args
    assert post_kwargs["headers"][constants.HEADER_CONTENT_TYPE] == "application/xyz"


def test_request_session_properties_headers(mock_get_and_post):
    get, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test_user",
            properties={
                "a": "1",
                "b": "2",
                "c": "more=v1,v2"
            }
        )
    )

    def assert_headers(headers):
        assert headers[constants.HEADER_SESSION] == "a=1,b=2,c=more%3Dv1%2Cv2"

    req.post("URL")
    _, post_kwargs = post.call_args
    assert_headers(post_kwargs["headers"])

    req.get("URL")
    _, get_kwargs = get.call_args
    assert_headers(get_kwargs["headers"])


def test_additional_request_post_headers(mock_get_and_post):
    """
    Tests that the `TrinoRequest.post` function can take addtional headers
    and that it combines them with the existing ones to perform the request.
    """
    _, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    sql = 'select 1'
    additional_headers = {
        'X-Trino-Fake-1': 'one',
        'X-Trino-Fake-2': 'two',
    }

    combined_headers = req.http_headers
    combined_headers.update(additional_headers)
    combined_headers.setdefault(constants.HEADER_CONTENT_TYPE, constants.CONTENT_TYPE_TEXT_UTF8)

    req.post(sql, additional_headers)

    # Validate that the post call was performed including the addtional headers
    _, post_kwargs = post.call_args
    assert post_kwargs['headers'] == combined_headers


def test_request_invalid_http_headers():
    with pytest.raises(ValueError) as value_error:
        TrinoRequest(
            host="coordinator",
            port=8080,
            client_session=ClientSession(
                user="test",
                headers={constants.HEADER_USER: "invalid_header"},
            ),
        )
    assert str(value_error.value).startswith("cannot override reserved HTTP header")


def test_request_client_tags_headers(mock_get_and_post):
    get, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test_user",
            client_tags=["tag1", "tag2"]
        ),
    )

    def assert_headers(headers):
        assert headers[constants.HEADER_CLIENT_TAGS] == "tag1,tag2"

    req.post("URL")
    _, post_kwargs = post.call_args
    assert_headers(post_kwargs["headers"])

    req.get("URL")
    _, get_kwargs = get.call_args
    assert_headers(get_kwargs["headers"])


def test_request_client_tags_headers_no_client_tags(mock_get_and_post):
    get, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test_user",
        )
    )

    def assert_headers(headers):
        assert constants.HEADER_CLIENT_TAGS not in headers

    req.post("URL")
    _, post_kwargs = post.call_args
    assert_headers(post_kwargs["headers"])

    req.get("URL")
    _, get_kwargs = get.call_args
    assert_headers(get_kwargs["headers"])


def test_enabling_https_automatically_when_using_port_443(mock_get_and_post):
    _, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
    )

    req.post("SELECT 1")
    post_args, _ = post.call_args
    parsed_url = urlparse(post_args[0])

    assert parsed_url.scheme == constants.HTTPS


def test_trino_request_accepts_a_bracketed_ipv6_host():
    # Connection always passes an unbracketed literal, so this covers direct construction.
    req = TrinoRequest(
        host="[::1]",
        port=8080,
        client_session=ClientSession(user="test"),
    )
    assert req.statement_url == "http://[::1]:8080/v1/statement"


def test_scheme_and_port_inference_are_inverses():
    assert scheme_for_port(constants.DEFAULT_TLS_PORT) == constants.HTTPS
    assert scheme_for_port(constants.DEFAULT_PORT) == constants.HTTP
    assert scheme_for_port(None) == constants.HTTP
    assert scheme_for_port(9999) == constants.HTTP

    assert port_for_scheme(constants.HTTPS) == constants.DEFAULT_TLS_PORT
    assert port_for_scheme(constants.HTTP) == constants.DEFAULT_PORT

    for port in (constants.DEFAULT_PORT, constants.DEFAULT_TLS_PORT):
        assert port_for_scheme(scheme_for_port(port)) == port


@pytest.mark.parametrize("http_scheme", ["", "ftp", "gopher"])
def test_invalid_http_scheme_is_rejected(http_scheme):
    with pytest.raises(ValueError, match="Invalid http_scheme"):
        TrinoRequest(
            host="coordinator",
            port=constants.DEFAULT_PORT,
            client_session=ClientSession(user="test"),
            http_scheme=http_scheme,
        )


def test_https_scheme(mock_get_and_post):
    _, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTPS,
    )

    req.post("SELECT 1")
    post_args, _ = post.call_args
    parsed_url = urlparse(post_args[0])

    assert parsed_url.scheme == constants.HTTPS
    assert parsed_url.port == constants.DEFAULT_TLS_PORT


def test_http_scheme_with_port(mock_get_and_post):
    _, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTP,
    )

    req.post("SELECT 1")
    post_args, _ = post.call_args
    parsed_url = urlparse(post_args[0])

    assert parsed_url.scheme == constants.HTTP
    assert parsed_url.port == constants.DEFAULT_TLS_PORT


def test_request_timeout():
    timeout = 0.1
    http_scheme = "http"
    host = "coordinator"
    port = 8080
    url = http_scheme + "://" + host + ":" + str(port) + constants.URL_STATEMENT_PATH

    def long_call(request, uri, headers):
        time.sleep(timeout * 2)
        return (200, headers, "delayed success")

    httpretty.enable()
    for method in [httpretty.POST, httpretty.GET]:
        httpretty.register_uri(method, url, body=long_call)

    # timeout without retry
    for request_timeout in [timeout, (timeout, timeout)]:
        req = TrinoRequest(
            host=host,
            port=port,
            client_session=ClientSession(
                user="test",
            ),
            http_scheme=http_scheme,
            max_attempts=1,
            request_timeout=request_timeout,
        )

        with pytest.raises(requests.exceptions.Timeout):
            req.get(url)

        with pytest.raises(requests.exceptions.Timeout):
            req.post("select 1")

    httpretty.disable()
    httpretty.reset()


@pytest.mark.parametrize("attempts", [1, 3, 5])
@httprettified
def test_oauth2_authentication_flow(attempts, sample_post_response_data):
    token = str(uuid.uuid4())
    challenge_id = str(uuid.uuid4())

    redirect_server = f"{REDIRECT_RESOURCE}/{challenge_id}"
    token_server = f"{TOKEN_RESOURCE}/{challenge_id}"

    post_statement_callback = PostStatementCallback(redirect_server, token_server, [token], sample_post_response_data)

    # bind post statement
    httpretty.register_uri(
        method=httpretty.POST,
        uri=f"{SERVER_ADDRESS}{constants.URL_STATEMENT_PATH}",
        body=post_statement_callback)

    # bind get token
    get_token_callback = GetTokenCallback(token_server, token, attempts)
    httpretty.register_uri(
        method=httpretty.GET,
        uri=token_server,
        body=get_token_callback)

    redirect_handler = RedirectHandler()

    request = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTPS,
        auth=trino.auth.OAuth2Authentication(redirect_auth_url_handler=redirect_handler))
    response = request.post("select 1")

    assert response.request.headers['Authorization'] == f"Bearer {token}"
    assert redirect_handler.redirect_server == redirect_server
    assert get_token_callback.attempts == 0
    assert len(_post_statement_requests()) == 2
    assert len(_get_token_requests(challenge_id)) == attempts


@httprettified
def test_oauth2_refresh_token_flow(sample_post_response_data):
    token = str(uuid.uuid4())
    challenge_id = str(uuid.uuid4())

    token_server = f"{TOKEN_RESOURCE}/{challenge_id}"

    post_statement_callback = PostStatementCallback(None, token_server, [token], sample_post_response_data)

    # bind post statement
    httpretty.register_uri(
        method=httpretty.POST,
        uri=f"{SERVER_ADDRESS}{constants.URL_STATEMENT_PATH}",
        body=post_statement_callback)

    # bind get token
    get_token_callback = GetTokenCallback(token_server, token)
    httpretty.register_uri(
        method=httpretty.GET,
        uri=token_server,
        body=get_token_callback)

    redirect_handler = RedirectHandlerWithException(
        trino.exceptions.TrinoAuthError(
            "Do not use redirect handler when there is no redirect_uri in the response"))

    request = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTPS,
        auth=trino.auth.OAuth2Authentication(redirect_auth_url_handler=redirect_handler))

    response = request.post("select 1")

    assert response.request.headers['Authorization'] == f"Bearer {token}"
    assert get_token_callback.attempts == 0
    assert len(_post_statement_requests()) == 2


@pytest.mark.parametrize("attempts", [6, 10])
@httprettified
def test_oauth2_exceed_max_attempts(attempts, sample_post_response_data):
    token = str(uuid.uuid4())
    challenge_id = str(uuid.uuid4())

    redirect_server = f"{REDIRECT_RESOURCE}/{challenge_id}"
    token_server = f"{TOKEN_RESOURCE}/{challenge_id}"

    post_statement_callback = PostStatementCallback(redirect_server, token_server, [token], sample_post_response_data)

    # bind post statement
    httpretty.register_uri(
        method=httpretty.POST,
        uri=f"{SERVER_ADDRESS}{constants.URL_STATEMENT_PATH}",
        body=post_statement_callback)

    # bind get token
    get_token_callback = GetTokenCallback(token_server, token, attempts)
    httpretty.register_uri(
        method=httpretty.GET,
        uri=f"{TOKEN_RESOURCE}/{challenge_id}",
        body=get_token_callback)

    redirect_handler = RedirectHandler()

    request = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTPS,
        auth=trino.auth.OAuth2Authentication(redirect_auth_url_handler=redirect_handler))
    with pytest.raises(trino.exceptions.TrinoAuthError) as exp:
        request.post("select 1")

    assert str(exp.value) == "Exceeded max attempts while getting the token"
    assert redirect_handler.redirect_server == redirect_server
    assert get_token_callback.attempts == attempts - _OAuth2TokenBearer.MAX_OAUTH_ATTEMPTS
    assert len(_post_statement_requests()) == 1
    assert len(_get_token_requests(challenge_id)) == _OAuth2TokenBearer.MAX_OAUTH_ATTEMPTS


@pytest.mark.parametrize("header,error", [
    ("", "Error: header WWW-Authenticate not available in the response."),
    ('Bearer"', 'Error: header info didn\'t have x_token_server'),
    ('x_redirect_server="redirect_server", x_token_server="token_server"', 'Error: header info didn\'t match x_redirect_server="redirect_server", x_token_server="token_server"'),  # noqa: E501
    ('Bearer x_redirect_server="redirect_server"', 'Error: header info didn\'t have x_token_server'),
])
@httprettified
def test_oauth2_authentication_missing_headers(header, error):
    # bind post statement
    httpretty.register_uri(
        method=httpretty.POST,
        uri=f"{SERVER_ADDRESS}{constants.URL_STATEMENT_PATH}",
        adding_headers={'WWW-Authenticate': header},
        status=401)

    request = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTPS,
        auth=trino.auth.OAuth2Authentication(redirect_auth_url_handler=RedirectHandler()))

    with pytest.raises(trino.exceptions.TrinoAuthError) as exp:
        request.post("select 1")

    assert str(exp.value) == error


@pytest.mark.parametrize("header", [
    'Bearer x_redirect_server="{redirect_server}", x_token_server="{token_server}", additional_challenge',
    'Bearer x_redirect_server="{redirect_server}", x_token_server="{token_server}", additional_challenge="value"',
    'Bearer x_token_server="{token_server}", x_redirect_server="{redirect_server}"',
    'Basic realm="Trino", Bearer x_redirect_server="{redirect_server}", x_token_server="{token_server}"',
    'Bearer x_redirect_server="{redirect_server}", x_token_server="{token_server}", Basic realm="Trino"',
    'Basic realm="Trino", Bearer realm="Trino", token_type="JWT", Bearer x_redirect_server="{redirect_server}", '
    'x_token_server="{token_server}"'
    'Bearer x_redirect_server="{redirect_server}",x_token_server="{token_server}",additional_challenge',
])
@httprettified
def test_oauth2_header_parsing(header, sample_post_response_data):
    token = str(uuid.uuid4())
    challenge_id = str(uuid.uuid4())

    redirect_server = f"{REDIRECT_RESOURCE}/{challenge_id}?role=test"
    token_server = f"{TOKEN_RESOURCE}/{challenge_id}"

    # noinspection PyUnusedLocal
    def post_statement(request, uri, response_headers):
        authorization = request.headers.get("Authorization")
        if authorization and authorization.replace("Bearer ", "") in token:
            return [200, response_headers, json.dumps(sample_post_response_data)]
        return [401, {'Www-Authenticate': header.format(redirect_server=redirect_server, token_server=token_server),
                      'Basic realm': '"Trino"'}, ""]

    # bind post statement
    httpretty.register_uri(
        method=httpretty.POST,
        uri=f"{SERVER_ADDRESS}{constants.URL_STATEMENT_PATH}",
        body=post_statement)

    # bind get token
    get_token_callback = GetTokenCallback(token_server, token)
    httpretty.register_uri(
        method=httpretty.GET,
        uri=token_server,
        body=get_token_callback)

    redirect_handler = RedirectHandler()

    response = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTPS,
        auth=trino.auth.OAuth2Authentication(redirect_auth_url_handler=redirect_handler)
    ).post("select 1")

    assert response.request.headers['Authorization'] == f"Bearer {token}"
    assert redirect_handler.redirect_server == redirect_server
    assert get_token_callback.attempts == 0
    assert len(_post_statement_requests()) == 2
    assert len(_get_token_requests(challenge_id)) == 1


@pytest.mark.parametrize("http_status", [400, 401, 500])
@httprettified
def test_oauth2_authentication_fail_token_server(http_status, sample_post_response_data):
    token = str(uuid.uuid4())
    challenge_id = str(uuid.uuid4())

    redirect_server = f"{REDIRECT_RESOURCE}/{challenge_id}"
    token_server = f"{TOKEN_RESOURCE}/{challenge_id}"

    post_statement_callback = PostStatementCallback(redirect_server, token_server, [token], sample_post_response_data)

    # bind post statement
    httpretty.register_uri(
        method=httpretty.POST,
        uri=f"{SERVER_ADDRESS}{constants.URL_STATEMENT_PATH}",
        body=post_statement_callback)

    httpretty.register_uri(
        method=httpretty.GET,
        uri=f"{TOKEN_RESOURCE}/{challenge_id}",
        status=http_status,
        body="error")

    redirect_handler = RedirectHandler()

    request = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTPS,
        auth=trino.auth.OAuth2Authentication(redirect_auth_url_handler=redirect_handler))

    with pytest.raises(trino.exceptions.TrinoAuthError) as exp:
        request.post("select 1")

    assert redirect_handler.redirect_server == redirect_server
    assert str(exp.value) == f"Error while getting the token response status code: {http_status}, body: error"
    assert len(_post_statement_requests()) == 1
    assert len(_get_token_requests(challenge_id)) == 1


@httprettified
def test_multithreaded_oauth2_authentication_flow(sample_post_response_data):
    redirect_handler = RedirectHandler()
    auth = trino.auth.OAuth2Authentication(redirect_auth_url_handler=redirect_handler)

    token_server = MultithreadedTokenServer(sample_post_response_data)

    class RunningThread(threading.Thread):
        lock = threading.Lock()

        def __init__(self):
            super().__init__()
            self.token = None

        def run(self) -> None:
            request = TrinoRequest(
                host="coordinator",
                port=constants.DEFAULT_TLS_PORT,
                client_session=ClientSession(
                    user="test",
                ),
                http_scheme=constants.HTTPS,
                auth=auth)
            for i in range(10):
                # apparently HTTPretty in the current version is not thread-safe
                # https://github.com/gabrielfalcao/HTTPretty/issues/209
                with RunningThread.lock:
                    response = request.post("select 1")
                self.token = response.request.headers["Authorization"].replace("Bearer ", "")

    threads = [RunningThread(), RunningThread(), RunningThread()]

    # run and join all threads
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    # should issue only 1 token and each thread should reuse it
    assert len(token_server.tokens) == 1
    for thread in threads:
        assert thread.token in token_server.tokens

    # should start only 1 challenge
    assert len(token_server.challenges.keys()) == 1
    for challenge_id, challenge in token_server.challenges.items():
        assert f"{REDIRECT_RESOURCE}/{challenge_id}" in redirect_handler.redirect_server
        assert challenge.attempts == 0
        assert len(_get_token_requests(challenge_id)) == 1
    # 3 threads * (10 POST /statement each + 1 replied request by authentication)
    assert len(_post_statement_requests()) == 31


@mock.patch("trino.client.TrinoRequest.http")
def test_trino_fetch_request(mock_requests, sample_get_response_data):
    mock_requests.Response.return_value.text = json.dumps(sample_get_response_data)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 200
    status = req.process(http_resp)

    assert status.next_uri == sample_get_response_data["nextUri"]
    assert status.id == sample_get_response_data["id"]
    assert status.rows == sample_get_response_data["data"]


@mock.patch("trino.client.TrinoRequest.http")
def test_trino_fetch_request_data_none(mock_requests, sample_get_response_data_none):
    mock_requests.Response.return_value.text = json.dumps(sample_get_response_data_none)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 200
    status = req.process(http_resp)

    assert status.next_uri == sample_get_response_data_none["nextUri"]
    assert status.id == sample_get_response_data_none["id"]
    assert status.rows == []


@mock.patch("trino.client.TrinoRequest.http")
def test_trino_fetch_error(mock_requests, sample_get_error_response_data):
    mock_requests.Response.return_value.text = json.dumps(sample_get_error_response_data)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 200
    with pytest.raises(trino.exceptions.TrinoUserError) as exception_info:
        req.process(http_resp)
    error = exception_info.value
    assert error.error_code == 1
    assert error.error_name == "SYNTAX_ERROR"
    assert error.error_type == "USER_ERROR"
    assert error.error_exception == "io.trino.spi.TrinoException"
    assert "stack" in error.failure_info
    assert len(error.failure_info["stack"]) == 36
    assert "suppressed" in error.failure_info
    assert (
        error.message
        == "line 1:15: Schema must be specified when session schema is not set"
    )
    assert error.error_location == (1, 15)
    assert error.query_id == "20210817_140827_00000_arvdv"


@pytest.mark.parametrize(
    "error_code, error_type, error_message",
    [
        (503, trino.exceptions.Http503Error, "service unavailable"),
        (504, trino.exceptions.Http504Error, "gateway timeout"),
        (404, trino.exceptions.HttpError, "error 404"),
    ],
)
def test_trino_connection_error(monkeypatch, error_code, error_type, error_message):
    monkeypatch.setattr(TrinoRequest.http.Response, "json", lambda x: {})

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = error_code
    with pytest.raises(error_type) as error:
        req.process(http_resp)
    assert error_message in str(error)


def test_trino_process_empty_200_response_error():
    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 200
    http_resp._content = b""
    with pytest.raises(trino.exceptions.TrinoConnectionError) as error:
        req.process(http_resp)
    assert "received empty response from server (status 200)" in str(error.value)


def test_extra_credential(mock_get_and_post):
    _, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
            extra_credential=[("a.username", "foo"), ("b.password", "bar")],
        ),
    )

    req.post("SELECT 1")
    _, post_kwargs = post.call_args
    headers = post_kwargs["headers"]
    assert constants.HEADER_EXTRA_CREDENTIAL in headers
    assert headers[constants.HEADER_EXTRA_CREDENTIAL] == "a.username=foo, b.password=bar"


def test_extra_credential_key_with_illegal_chars():
    with pytest.raises(ValueError) as e_info:
        TrinoRequest(
            host="coordinator",
            port=constants.DEFAULT_TLS_PORT,
            client_session=ClientSession(
                user="test",
                extra_credential=[("a=b", "")],
            ),
        )

    assert str(e_info.value) == "whitespace or '=' are disallowed in extra credential 'a=b'"


def test_extra_credential_key_non_ascii():
    with pytest.raises(ValueError) as e_info:
        TrinoRequest(
            host="coordinator",
            port=constants.DEFAULT_TLS_PORT,
            client_session=ClientSession(
                user="test",
                extra_credential=[("的", "")],
            ),
        )

    assert str(e_info.value) == "only ASCII characters are allowed in extra credential '的'"


def test_extra_credential_value_encoding(mock_get_and_post):
    _, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
            extra_credential=[("foo", "bar 的")],
        ),
    )

    req.post("SELECT 1")
    _, post_kwargs = post.call_args
    headers = post_kwargs["headers"]
    assert constants.HEADER_EXTRA_CREDENTIAL in headers
    assert headers[constants.HEADER_EXTRA_CREDENTIAL] == "foo=bar+%E7%9A%84"


def test_extra_credential_value_object(mock_get_and_post):
    _, post = mock_get_and_post

    class TestCredential:
        value = "initial"

        def __str__(self):
            return self.value

    credential = TestCredential()

    req = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(
            user="test",
            extra_credential=[("foo", credential)]
        )
    )

    req.post("SELECT 1")
    _, post_kwargs = post.call_args
    headers = post_kwargs["headers"]
    assert constants.HEADER_EXTRA_CREDENTIAL in headers
    assert headers[constants.HEADER_EXTRA_CREDENTIAL] == "foo=initial"

    # Make a second request, assert that credential has changed
    credential.value = "changed"
    req.post("SELECT 1")
    _, post_kwargs = post.call_args
    headers = post_kwargs["headers"]
    assert constants.HEADER_EXTRA_CREDENTIAL in headers
    assert headers[constants.HEADER_EXTRA_CREDENTIAL] == "foo=changed"


@pytest.fixture
def recorded_sleeps(monkeypatch):
    """Replace the retry back-off sleep with a recorder, so retry tests don't wait."""
    sleeps = []
    monkeypatch.setattr("trino.client.sleep", sleeps.append)
    return sleeps


@pytest.fixture
def frozen_now(monkeypatch):
    """Freeze the client's clock at 2026-12-11 12:00:00 UTC."""
    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc).astimezone(tz)

    monkeypatch.setattr("trino.client.datetime", FrozenDatetime)


class RetryRecorder:
    def __init__(self, error=None, result=None):
        self.__name__ = "RetryRecorder"
        self._retry_count = 0
        self._error = error
        self._result = result

    def __call__(self, *args, **kwargs):
        self._retry_count += 1
        if self._error is not None:
            raise self._error
        if self._result is not None:
            return self._result

    @property
    def retry_count(self):
        return self._retry_count


@pytest.mark.parametrize(
    "auth_class, retry_exception_class",
    [
        pytest.param(KerberosAuthentication, KerberosExchangeError, marks=requires_kerberos),
        pytest.param(GSSAPIAuthentication, SPNEGOExchangeError, marks=requires_gssapi),
    ]
)
@pytest.mark.usefixtures("recorded_sleeps")
def test_authentication_fail_retry(auth_class, retry_exception_class, monkeypatch):
    post_retry = RetryRecorder(error=retry_exception_class())
    monkeypatch.setattr(TrinoRequest.http.Session, "post", post_retry)

    get_retry = RetryRecorder(error=retry_exception_class())
    monkeypatch.setattr(TrinoRequest.http.Session, "get", get_retry)

    attempts = 3
    kerberos_auth = auth_class()
    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
        ),
        http_scheme=constants.HTTPS,
        auth=kerberos_auth,
        max_attempts=attempts,
    )

    with pytest.raises(retry_exception_class):
        req.post("URL")
    assert post_retry.retry_count == attempts

    with pytest.raises(retry_exception_class):
        req.get("URL")
    assert get_retry.retry_count == attempts


@pytest.mark.parametrize(
    "auth_class",
    [
        pytest.param(KerberosAuthentication, marks=requires_kerberos),
        pytest.param(GSSAPIAuthentication, marks=requires_gssapi),
    ]
)
def test_authentication_ca_bundle_deprecated(auth_class):
    with pytest.warns(DeprecationWarning) as record:
        auth = auth_class(ca_bundle="/path/to/ca.pem")

    assert len(record) == 1
    assert record[0].category is DeprecationWarning
    assert str(record[0].message) == (
        "ca_bundle is deprecated, use the verify argument of trino.dbapi.connect instead"
    )
    assert record[0].filename == __file__

    req = TrinoRequest(
        host="coordinator",
        port=8443,
        client_session=ClientSession(user="test"),
        http_scheme=constants.HTTPS,
        auth=auth,
        verify=False,
    )
    assert req._http_session.verify == "/path/to/ca.pem"


@pytest.mark.parametrize(
    "auth_class",
    [
        pytest.param(KerberosAuthentication, marks=requires_kerberos),
        pytest.param(GSSAPIAuthentication, marks=requires_gssapi),
    ]
)
def test_authentication_without_ca_bundle(auth_class):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        auth = auth_class()

    req = TrinoRequest(
        host="coordinator",
        port=8443,
        client_session=ClientSession(user="test"),
        http_scheme=constants.HTTPS,
        auth=auth,
        verify=False,
    )
    assert req._http_session.verify is False


@pytest.mark.parametrize("status_code, attempts", [
    (502, 3),
    (503, 3),
    (504, 3),
    (520, 3),
    (521, 3),
    (522, 3),
    (523, 3),
    (524, 3),
])
def test_5XX_error_retry(status_code, attempts, recorded_sleeps, monkeypatch):
    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = status_code

    post_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "post", post_retry)

    get_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "get", get_retry)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
        ),
        max_attempts=attempts
    )

    req.post("URL")
    assert post_retry.retry_count == attempts

    req.get("URL")
    assert get_retry.retry_count == attempts

    assert len(recorded_sleeps) == 2 * (attempts - 1)


@pytest.mark.parametrize("retry_after, expected_sleep", [
    (2, 2),
    ("2", 2),
    ("Fri, 11 Dec 2026 12:00:10 GMT", 10),
    ("Fri, 11 Dec 2026 11:59:50 GMT", 0),
])
@pytest.mark.usefixtures("frozen_now")
def test_429_error_retry(monkeypatch, recorded_sleeps, retry_after, expected_sleep):
    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 429
    http_resp.headers["Retry-After"] = retry_after

    post_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "post", post_retry)

    get_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "get", get_retry)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
        ),
        max_attempts=3
    )

    req.post("URL")
    assert post_retry.retry_count == req.max_attempts

    req.get("URL")
    assert get_retry.retry_count == req.max_attempts

    assert recorded_sleeps == [expected_sleep] * ((req.max_attempts - 1) * 2)


@pytest.mark.parametrize("retry_after", ["", "invalid", "1.5", "Fri Dec 11 12:00:10 2026"])
def test_429_error_retry_with_unsupported_retry_after(monkeypatch, recorded_sleeps, retry_after):
    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 429
    http_resp.headers["Retry-After"] = retry_after

    post_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "post", post_retry)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(user="test"),
        max_attempts=3,
        handle_retry=_RetryWithExponentialBackoff(base=1, jitter=False),
    )

    response = req.post("URL")
    assert response.status_code == 429
    assert post_retry.retry_count == 3
    assert recorded_sleeps == [2, 4]


@pytest.mark.usefixtures("recorded_sleeps")
def test_502_after_error_does_not_raise(monkeypatch):
    first_attempt = True

    def mock_post(*args, **kwargs):
        nonlocal first_attempt
        if first_attempt:
            first_attempt = False
            raise TrinoRequest.HTTP_EXCEPTIONS[0]()
        resp = TrinoRequest.http.Response()
        resp.status_code = 502
        return resp

    monkeypatch.setattr(TrinoRequest.http.Session, "post", mock_post)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(user="test"),
        max_attempts=2,
    )

    resp = req.post("URL")
    assert resp.status_code == 502


def test_empty_200_response_retry(monkeypatch):
    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 200
    http_resp._content = b""

    post_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "post", post_retry)

    get_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "get", get_retry)

    attempts = 3
    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(user="test"),
        max_attempts=attempts,
    )

    req.post("SELECT 1")
    assert post_retry.retry_count == attempts

    req.get("URL")
    assert get_retry.retry_count == attempts


@pytest.mark.parametrize("method_name", ["_get", "_post", "_delete"])
def test_empty_200_transport_response_does_not_retry(method_name, monkeypatch):
    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = 200
    http_resp._content = b""

    retry = RetryRecorder(result=http_resp)
    session_method = method_name.removeprefix("_")
    monkeypatch.setattr(TrinoRequest.http.Session, session_method, retry)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(user="test"),
        max_attempts=3,
    )

    getattr(req, method_name)("URL")
    assert retry.retry_count == 1


@pytest.mark.parametrize("status_code", [
    501,
    # Cloudflare TLS/configuration errors not treated as transient
    525,
    526,
    530,
])
def test_error_no_retry(status_code, monkeypatch):
    http_resp = TrinoRequest.http.Response()
    http_resp.status_code = status_code

    post_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "post", post_retry)

    get_retry = RetryRecorder(result=http_resp)
    monkeypatch.setattr(TrinoRequest.http.Session, "get", get_retry)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
        ),
        max_attempts=3,
    )

    req.post("URL")
    assert post_retry.retry_count == 1

    req.get("URL")
    assert get_retry.retry_count == 1


class FakeGatewayResponse:
    def __init__(self, http_response, redirect_count=1):
        self.__name__ = "FakeGatewayResponse"
        self.http_response = http_response
        self.redirect_count = redirect_count
        self.count = 0

    def __call__(self, *args, **kwargs):
        self.count += 1
        if self.count == self.redirect_count:
            return self.http_response
        http_response = TrinoRequest.http.Response()
        http_response.status_code = 301
        http_response.headers["Location"] = "http://1.2.3.4:8080/new-path/"
        assert http_response.is_redirect
        return http_response


def test_trino_query_response_headers(sample_get_response_data):
    """
    Validates that the `TrinoQuery.execute` function can take addtional headers
    that are pass the the provided request instance post function call and it
    returns a `TrinoResult` instance.
    """

    class MockResponse(mock.Mock):
        # Fake response class
        @property
        def headers(self):
            return {
                'X-Trino-Fake-1': 'one',
                'X-Trino-Fake-2': 'two',
            }

        @property
        def text(self):
            return json.dumps(sample_get_response_data)

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test",
            source="test",
            catalog="test",
            schema="test",
            properties={},
        ),
        http_scheme="http",
    )

    sql = 'execute my_stament using 1, 2, 3'
    additional_headers = {
        constants.HEADER_PREPARED_STATEMENT: 'my_statement=added_prepare_statement_header',
        constants.HEADER_CLIENT_CAPABILITIES: 'PARAMETRIC_DATETIME,SESSION_AUTHORIZATION'
    }

    # Patch the post function to avoid making the requests, as well as to
    # validate that the function was called with the right arguments.
    with mock.patch.object(req, 'post', return_value=MockResponse()) as mock_post:
        query = TrinoQuery(
            request=req,
            query=sql
        )
        result = query.execute(additional_http_headers=additional_headers)

        # Validate the the post function was called with the right argguments
        mock_post.assert_called_once_with(sql, additional_headers)

        # Validate the result is an instance of TrinoResult
        assert isinstance(result, TrinoResult)


def test_stats_callback_cannot_mutate_query_stats():
    received = []

    def stats_callback(stats):
        received.append(stats)
        stats["state"] = "MUTATED"
        stats["rootStage"]["subStages"][0]["stageId"] = "999"

    query = TrinoQuery(
        request=TrinoRequest(
            host="coordinator",
            port=8080,
            client_session=ClientSession(user="test"),
            http_scheme="http",
        ),
        query="SELECT 1",
        stats_callback=stats_callback,
    )
    query._stats = {
        "queryId": "q1",
        "state": "RUNNING",
        "rootStage": {"stageId": "0", "subStages": [{"stageId": "1"}]},
    }

    query._report_stats()

    assert received == [{
        "queryId": "q1",
        "state": "MUTATED",
        "rootStage": {"stageId": "0", "subStages": [{"stageId": "999"}]},
    }]
    assert query.stats == {
        "queryId": "q1",
        "state": "RUNNING",
        "rootStage": {"stageId": "0", "subStages": [{"stageId": "1"}]},
    }


_HEARTBEAT_NEXT_URI = "http://coordinator/v1/statement/q/1"


class _FakeHeartbeatRequest(TrinoRequest):
    """Base for fake TrinoRequest subclasses used in heartbeat tests."""

    def __init__(self, client_session):
        super().__init__(
            host="coordinator",
            port=8080,
            client_session=client_session,
            http_scheme="http",
        )
        self.head_calls = []
        # cancel() issues a DELETE. Serve 204 so it succeeds without real HTTP.
        self._delete = self._serve_no_content

    def _serve_no_content(self, url, **kwargs):
        return self._canned_response(None, status_code=204)

    def _canned_response(self, payload, status_code=200):
        response = requests.Response()
        response.status_code = status_code
        if payload is not None:
            response._content = json.dumps(payload).encode("utf-8")
        return response


class _ScriptedHeadRequest(_FakeHeartbeatRequest):
    """Serves scripted HEAD responses (status codes or exceptions) and records the calls."""

    def __init__(self, responses):
        super().__init__(ClientSession(user="test"))
        self._responses = iter(responses)
        self.head_timeouts = []

    def _head(self, url, timeout):
        self.head_calls.append(url)
        self.head_timeouts.append(timeout)
        item = next(self._responses)
        if isinstance(item, Exception):
            raise item
        return self._canned_response(None, status_code=item)


def _scripted_query(responses, next_uri=_HEARTBEAT_NEXT_URI):
    """A query whose request serves scripted HEAD responses."""
    req = _ScriptedHeadRequest(responses)
    query = TrinoQuery(req, query="SELECT 1")
    query._next_uri = next_uri
    return query, req


def test_heartbeat_sends_head_to_next_uri_and_reschedules():
    query, req = _scripted_query([200])
    query._heartbeat._deadline = 0.0

    query._maybe_heartbeat()

    assert req.head_calls == [_HEARTBEAT_NEXT_URI]
    assert req.head_timeouts == [(_Heartbeat.HEAD_TIMEOUT_CAP, _Heartbeat.HEAD_TIMEOUT_CAP)]
    # A successful beat pushes the deadline forward instead of disabling it
    assert time.monotonic() < query._heartbeat._deadline < math.inf


def test_heartbeat_before_the_deadline_sends_nothing():
    # Default construction sets a deadline far in the future
    query, req = _scripted_query([])

    query._maybe_heartbeat()

    assert req.head_calls == []


# 404 means this query is gone on the server, the next fetch() will show why anyway.
# 405 means the server does not support HEAD requests at all.
@pytest.mark.parametrize("status_code", (404, 405))
def test_gone_or_unsupported_response_disables_heartbeats(status_code):
    query, req = _scripted_query([status_code])
    query._heartbeat._deadline = 0.0

    query._maybe_heartbeat()

    assert req.head_calls == [_HEARTBEAT_NEXT_URI]
    assert query._heartbeat._deadline == math.inf

    # TrinoResult calls _maybe_heartbeat for every row it serves. After a 404 or 405 it
    # doesn't send another HEAD.
    query._maybe_heartbeat()

    assert req.head_calls == [_HEARTBEAT_NEXT_URI]


def test_heartbeat_disables_after_max_consecutive_failures():
    max_failures = _Heartbeat.MAX_FAILURES
    query, req = _scripted_query([Exception("boom")] * max_failures)

    for _ in range(max_failures):
        query._heartbeat._deadline = 0.0
        query._maybe_heartbeat()

    assert len(req.head_calls) == max_failures
    assert query._heartbeat._deadline == math.inf

    query._maybe_heartbeat()

    assert len(req.head_calls) == max_failures


def test_heartbeat_success_resets_the_failure_counter():
    # Only three CONSECUTIVE failures disable heartbeats. The 200 in the middle resets the count.
    responses = [Exception("boom")] * 2 + [200] + [Exception("boom")] * 3
    query, req = _scripted_query(responses)

    for _ in range(len(responses)):
        query._heartbeat._deadline = 0.0
        query._maybe_heartbeat()

    assert len(req.head_calls) == len(responses)
    assert query._heartbeat._deadline == math.inf


def test_heartbeat_error_response_resets_the_failure_counter():
    # A response of any status proves the server is reachable. Only network
    # failures count toward disabling heartbeats.
    responses = [Exception("boom")] * 2 + [503] + [Exception("boom")] * 2
    query, req = _scripted_query(responses)

    for _ in range(len(responses)):
        query._heartbeat._deadline = 0.0
        query._maybe_heartbeat()

    assert len(req.head_calls) == len(responses)
    assert query._heartbeat._deadline < math.inf


def test_heartbeat_skips_when_next_uri_is_none():
    query, req = _scripted_query([], next_uri=None)
    query._heartbeat._deadline = 0.0

    query._maybe_heartbeat()

    assert req.head_calls == []


def test_heartbeat_skips_when_the_query_is_finished():
    query, req = _scripted_query([])
    query._finished = True
    query._heartbeat._deadline = 0.0

    query._maybe_heartbeat()

    assert req.head_calls == []


class _HeartbeatRecordingRequest(_FakeHeartbeatRequest):
    """Serves canned response pages and records heartbeat HEAD calls."""

    def __init__(self, pages, heartbeat_interval):
        super().__init__(ClientSession(user="test", heartbeat_interval=heartbeat_interval))
        self._pages = iter(pages)
        # Replace the transports behind get/post so the public methods still run
        # their normal response processing.
        self._get_statement = self._serve_page
        self._post_statement = self._serve_page

    def _serve_page(self, url, **kwargs):
        return self._canned_response(next(self._pages))

    def _head(self, url, timeout):
        self.head_calls.append(url)
        return self._canned_response(None)


def _heartbeat_page(next_uri=None, data=None):
    page = {
        "id": "q1",
        "infoUri": "http://coordinator/query.html?q1",
        "stats": {"state": "RUNNING"},
        "columns": [{"name": "x", "type": "integer", "typeSignature": {"rawType": "integer", "arguments": []}}],
    }
    if next_uri is not None:
        page["nextUri"] = next_uri
    if data is not None:
        page["data"] = data
    return page


_HEARTBEAT_URI_1 = "http://coordinator/v1/statement/executing/q1/1"
_HEARTBEAT_URI_2 = "http://coordinator/v1/statement/executing/q1/2"


@httprettified
def test_heartbeat_head_bypasses_the_retry_wrapper():
    # The retry wrapper resends a 503. A heartbeat HEAD goes out once.
    url = "http://coordinator:8080/v1/statement/executing/q1/1"
    httpretty.register_uri(httpretty.HEAD, url, status=503)
    request = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(user="test"),
        http_scheme="http",
        max_attempts=3,
    )

    request._head(url, timeout=5)

    assert len([r for r in httpretty.latest_requests() if r.method == "HEAD"]) == 1


@httprettified
def test_heartbeat_head_follows_redirects():
    # A gateway may answer with a redirect to the coordinator. The heartbeat only
    # renews the server-side deadline if the HEAD follows it.
    gateway_url = "http://gateway:8080/v1/statement/executing/q1/1"
    coordinator_url = "http://coordinator:8080/v1/statement/executing/q1/1"
    httpretty.register_uri(httpretty.HEAD, gateway_url, status=302, adding_headers={"Location": coordinator_url})
    httpretty.register_uri(httpretty.HEAD, coordinator_url, status=200)
    request = TrinoRequest(
        host="gateway",
        port=8080,
        client_session=ClientSession(user="test"),
        http_scheme="http",
    )

    response = request._head(gateway_url, timeout=5)

    assert response.status_code == 200

    head_requests = [request for request in httpretty.latest_requests() if request.method == "HEAD"]
    requested_hosts = [request.headers.get("Host") for request in head_requests]
    assert requested_hosts == ["gateway:8080", "coordinator:8080"]


def test_heartbeat_disabled_when_interval_is_zero():
    request = _FakeHeartbeatRequest(ClientSession(user="test", heartbeat_interval=0.0))
    query = TrinoQuery(request, query="SELECT 1")

    assert query._heartbeat._deadline == math.inf


def test_heartbeat_sends_nothing_after_cancel():
    query, req = _scripted_query([])

    query.cancel()
    query._heartbeat._deadline = 0.0
    query._maybe_heartbeat()

    assert req.head_calls == []


def test_fetch_defers_the_heartbeat():
    # A processed fetch() response proves the client is alive, so it pushes the deadline
    # forward. A beat that was due before the fetch is no longer due after it.
    request = _HeartbeatRecordingRequest(
        pages=[
            _heartbeat_page(next_uri=_HEARTBEAT_URI_2, data=[[1]]),
            _heartbeat_page(data=[[2]]),
        ],
        heartbeat_interval=30,
    )
    request._next_uri = _HEARTBEAT_URI_1
    query = TrinoQuery(request, query="SELECT 1")
    query._heartbeat._deadline = 0.0

    rows = query.fetch()

    assert query._heartbeat._deadline > time.monotonic()

    list(TrinoResult(query, rows))

    assert request.head_calls == []


def test_delay_exponential_without_jitter():
    max_delay = 1200.0
    get_delay = _DelayExponential(base=5, jitter=False, max_delay=max_delay)
    results = [
        10.0,
        20.0,
        40.0,
        80.0,
        160.0,
        320.0,
        640.0,
        max_delay,  # rather than 1280.0
        max_delay,  # rather than 2560.0
    ]
    for i, result in enumerate(results, start=1):
        assert get_delay(i) == result


def test_delay_exponential_with_jitter():
    max_delay = 120.0
    get_delay = _DelayExponential(base=10, jitter=False, max_delay=max_delay)
    for i in range(10):
        assert get_delay(i) <= max_delay


class SomeException(Exception):
    pass


def test_retry_with(recorded_sleeps):
    max_attempts = 3
    with_retry = _retry_with(
        handle_retry=_RetryWithExponentialBackoff(),
        handled_exceptions=[SomeException],
        conditions={},
        max_attempts=max_attempts,
    )

    class FailerUntil:
        def __init__(self, until=1):
            self.attempt = 0
            self._until = until

        def __call__(self):
            self.attempt += 1
            if self.attempt > self._until:
                return
            raise SomeException(self.attempt)

    # succeeds on the last attempt: waits after each of the two failed attempts
    succeeding = FailerUntil(2)
    with_retry(succeeding.__call__)()
    assert succeeding.attempt == max_attempts
    assert len(recorded_sleeps) == 2

    recorded_sleeps.clear()

    # fails on every attempt: raises the last exception, without waiting after the last attempt
    failing = FailerUntil(3)
    with pytest.raises(SomeException, match="3"):
        with_retry(failing.__call__)()
    assert failing.attempt == max_attempts
    assert len(recorded_sleeps) == max_attempts - 1


def assert_headers_with_roles(headers: Dict[str, str], roles: Optional[str]):
    if roles is None:
        assert constants.HEADER_ROLE not in headers
    else:
        assert headers[constants.HEADER_ROLE] == roles
    assert headers[constants.HEADER_USER] == "test_user"


def test_request_headers_role_hive_all(mock_get_and_post):
    get, post = mock_get_and_post
    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test_user",
            roles={"hive": "ALL"}
        ),
    )

    req.post("URL")
    _, post_kwargs = post.call_args
    assert_headers_with_roles(post_kwargs["headers"], "hive=ALL")

    req.get("URL")
    _, get_kwargs = get.call_args
    assert_headers_with_roles(post_kwargs["headers"], "hive=ALL")


def test_request_headers_role_admin(mock_get_and_post):
    get, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test_user",
            roles={"system": "admin"}
        ),
    )
    roles = "system=" + urllib.parse.quote("ROLE{admin}")

    req.post("URL")
    _, post_kwargs = post.call_args
    assert_headers_with_roles(post_kwargs["headers"], roles)

    req.get("URL")
    _, get_kwargs = get.call_args
    assert_headers_with_roles(post_kwargs["headers"], roles)


def test_request_headers_role_empty(mock_get_and_post):
    get, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test_user",
            roles=None,
        ),
    )

    req.post("URL")
    _, post_kwargs = post.call_args
    assert_headers_with_roles(post_kwargs["headers"], None)

    req.get("URL")
    _, get_kwargs = get.call_args
    assert_headers_with_roles(post_kwargs["headers"], None)


def assert_headers_timezone(headers: Dict[str, str], timezone: str):
    assert headers[constants.HEADER_TIMEZONE] == timezone


def test_request_headers_with_timezone(mock_get_and_post):
    get, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test_user",
            timezone="Europe/Brussels"
        ),
    )

    req.post("URL")
    _, post_kwargs = post.call_args
    assert_headers_timezone(post_kwargs["headers"], "Europe/Brussels")

    req.get("URL")
    _, get_kwargs = get.call_args
    assert_headers_timezone(post_kwargs["headers"], "Europe/Brussels")


def test_request_headers_without_timezone(mock_get_and_post):
    get, post = mock_get_and_post

    req = TrinoRequest(
        host="coordinator",
        port=8080,
        client_session=ClientSession(
            user="test_user",
        ),
    )
    localzone = get_localzone_name()

    req.post("URL")
    _, post_kwargs = post.call_args
    assert_headers_timezone(post_kwargs["headers"], localzone)

    req.get("URL")
    _, get_kwargs = get.call_args
    assert_headers_timezone(post_kwargs["headers"], localzone)


def test_request_with_invalid_timezone(mock_get_and_post):
    with pytest.raises(ZoneInfoNotFoundError) as zinfo_error:
        TrinoRequest(
            host="coordinator",
            port=8080,
            client_session=ClientSession(
                user="test_user",
                timezone="INVALID_TIMEZONE"
            ),
        )
    assert str(zinfo_error.value).startswith("'No time zone found with key")


class TestShardedPassword(TestCase):
    def test_store_short_password(self):
        # set the keyring to mock class
        keyring.set_keyring(MockKeyring())

        host = "trino.com"
        short_password = "x" * 10

        cache = _OAuth2KeyRingTokenCache()
        cache.store_token_to_cache(host, short_password)

        retrieved_password = cache.get_token_from_cache(host)
        self.assertEqual(short_password, retrieved_password)

    def test_store_long_password(self):
        # set the keyring to mock class
        keyring.set_keyring(MockKeyring())

        host = "trino.com"
        long_password = "x" * 3000

        cache = _OAuth2KeyRingTokenCache()
        cache.store_token_to_cache(host, long_password)

        retrieved_password = cache.get_token_from_cache(host)
        self.assertEqual(long_password, retrieved_password)


class MockKeyring(keyring.backend.KeyringBackend):
    def __init__(self):
        self.file_location = self._generate_test_root_dir()

    @staticmethod
    def _generate_test_root_dir():
        import tempfile

        return tempfile.mkdtemp(prefix="trino-python-client-unit-test-")

    def file_path(self, servicename, username):
        from os.path import join

        file_location = self.file_location
        file_name = f"{servicename}_{username}.txt"
        return join(file_location, file_name)

    def set_password(self, servicename, username, password):
        file_path = self.file_path(servicename, username)

        with open(file_path, "w") as file:
            file.write(password)

    def get_password(self, servicename, username):
        import os

        file_path = self.file_path(servicename, username)
        if not os.path.exists(file_path):
            return None

        with open(file_path, "r") as file:
            password = file.read()

        return password

    def delete_password(self, servicename, username):
        import os

        file_path = self.file_path(servicename, username)
        if not os.path.exists(file_path):
            return None

        os.remove(file_path)


def test_trino_request_headers_encoding_default_behavior():
    session = ClientSession(user="test", encoding=None)

    # Case 1: Both available -> No header
    with mock.patch("trino.client.CODECS_UNAVAILABLE", {}):
        req = TrinoRequest("host", 8080, session)
        assert constants.HEADER_ENCODING not in req.http_headers

    # Case 2: Zstd missing -> Header set with json+lz4,json
    with mock.patch("trino.client.CODECS_UNAVAILABLE", {"zstd": "Not installed"}):
        req = TrinoRequest("host", 8080, session)
        assert req.http_headers[constants.HEADER_ENCODING] == "json+lz4,json"

    # Case 3: Lz4 missing -> Header set with json+zstd,json
    with mock.patch("trino.client.CODECS_UNAVAILABLE", {"lz4": "Not installed"}):
        req = TrinoRequest("host", 8080, session)
        assert req.http_headers[constants.HEADER_ENCODING] == "json+zstd,json"

    # Case 4: Both missing -> Header set with json
    with mock.patch("trino.client.CODECS_UNAVAILABLE", {"lz4": "Not installed", "zstd": "Not installed"}):
        req = TrinoRequest("host", 8080, session)
        assert req.http_headers[constants.HEADER_ENCODING] == "json"


def test_decoder_factory_raises_with_message_on_missing_zstd():
    mapper = mock.Mock()
    factory = CompressedQueryDataDecoderFactory(mapper)
    error_message = "No module named 'zstandard'"
    with mock.patch("trino.client.CODECS_UNAVAILABLE", {"zstd": error_message}):
        with pytest.raises(
            ValueError,
            match=f"zstd is not installed so json\\+zstd encoding is not supported: {error_message}"
        ):
            factory.create("json+zstd")


def test_decoder_factory_raises_with_message_on_missing_lz4():
    mapper = mock.Mock()
    factory = CompressedQueryDataDecoderFactory(mapper)
    error_message = "No module named 'lz4.block'"
    with mock.patch("trino.client.CODECS_UNAVAILABLE", {"lz4": error_message}):
        with pytest.raises(
            ValueError,
            match=f"lz4 is not installed so json\\+lz4 encoding is not supported: {error_message}"
        ):
            factory.create("json+lz4")


class _FinishedQuery:
    """Query stub that is already finished. All rows come from the initial batch."""
    finished = True

    def fetch(self):
        return []

    def _maybe_heartbeat(self):
        pass


@pytest.mark.parametrize("consecutive_failures", (1, 2, 3))
def test_trino_result_resumes_after_transient_error_in_rows_iterator(consecutive_failures):
    class FlakyIterator:
        """Fails a given number of times at the third row, succeeds when retried."""
        def __init__(self, failures):
            self._rows = iter([[1], [2], [3]])
            self._served = 0
            self._remaining_failures = failures

        def __iter__(self):
            return self

        def __next__(self):
            if self._served == 2 and self._remaining_failures > 0:
                self._remaining_failures -= 1
                raise IOError("segment download failed")
            self._served += 1
            return next(self._rows)

    result = TrinoResult(_FinishedQuery(), FlakyIterator(consecutive_failures))
    it = iter(result)
    assert next(it) == [1]
    assert next(it) == [2]
    # Each retry surfaces the error again until the underlying iterator recovers
    for _ in range(consecutive_failures):
        with pytest.raises(IOError):
            next(it)
    # The iterator stays usable and resumes where the failure happened
    assert next(it) == [3]
    with pytest.raises(StopIteration):
        next(it)
    assert result.rownumber == 3


def test_trino_result_reraises_persistent_error_instead_of_stopping():
    class FailingIterator:
        def __init__(self):
            self._count = 0

        def __iter__(self):
            return self

        def __next__(self):
            if self._count >= 3:
                raise IOError("segment download failed")
            self._count += 1
            return [self._count]

    result = TrinoResult(_FinishedQuery(), FailingIterator())
    it = iter(result)
    assert [next(it), next(it), next(it)] == [[1], [2], [3]]
    # The error keeps surfacing instead of turning into StopIteration
    # which dbapi would report as a normally exhausted result set
    with pytest.raises(IOError):
        next(it)
    with pytest.raises(IOError):
        next(it)


def test_trino_result_resumes_after_transient_fetch_error():
    class FlakyQuery:
        def __init__(self):
            self.finished = False
            self._fetches = 0

        def fetch(self):
            self._fetches += 1
            if self._fetches == 1:
                raise IOError("connection reset")
            self.finished = True
            return [[2]]

        def _maybe_heartbeat(self):
            pass

    result = TrinoResult(FlakyQuery(), [[1]])
    it = iter(result)
    # The next batch is prefetched before the first row is served so the
    # fetch error surfaces before any rows
    with pytest.raises(IOError):
        next(it)
    assert next(it) == [1]
    assert next(it) == [2]
    with pytest.raises(StopIteration):
        next(it)


@httprettified
def test_execute_drains_spooled_update_query_with_trailing_page():
    """An update statement whose count row arrives over the spooling protocol still has a
    trailing page to drain. The rows are a lazy iterator at that point, so the drain loop
    must chain onto it rather than use list concatenation.
    """
    query_id = "20210817_140827_00000_arvdv"
    statement_path = f"{SERVER_ADDRESS}{constants.URL_STATEMENT_PATH}"

    def statement_uri(token):
        return f"{statement_path}/{query_id}/{token}"

    columns = [{
        "name": "rows",
        "type": "bigint",
        "typeSignature": {"rawType": "bigint", "arguments": [], "typeArguments": []},
    }]
    # The update-count row is delivered as a base64 encoded inline segment.
    encoded_rows = base64.b64encode(b"[[3]]").decode("utf8")

    post_response = {
        "id": query_id,
        "nextUri": statement_uri(1),
        "infoUri": f"{SERVER_ADDRESS}/query.html?{query_id}",
        "stats": {"state": "QUEUED"},
    }
    spooled_update_response = {
        "id": query_id,
        "nextUri": statement_uri(2),
        "infoUri": f"{SERVER_ADDRESS}/query.html?{query_id}",
        "updateType": "INSERT",
        "updateCount": 3,
        "columns": columns,
        "data": {
            "encoding": "json",
            "segments": [{
                "type": "inline",
                "metadata": {"uncompressedSize": "5", "segmentSize": "5"},
                "data": encoded_rows,
            }],
        },
        "stats": {"state": "FINISHED"},
    }
    # Trailing page with no data. It only moves the query to a terminal state.
    final_response = {
        "id": query_id,
        "infoUri": f"{SERVER_ADDRESS}/query.html?{query_id}",
        "updateType": "INSERT",
        "updateCount": 3,
        "columns": columns,
        "stats": {"state": "FINISHED"},
    }

    httpretty.register_uri(method=httpretty.POST, uri=statement_path, body=json.dumps(post_response))
    httpretty.register_uri(method=httpretty.GET, uri=statement_uri(1), body=json.dumps(spooled_update_response))
    httpretty.register_uri(method=httpretty.GET, uri=statement_uri(2), body=json.dumps(final_response))

    request = TrinoRequest(
        host="coordinator",
        port=constants.DEFAULT_TLS_PORT,
        client_session=ClientSession(user="test", encoding="json"),
        http_scheme=constants.HTTPS,
    )
    query = TrinoQuery(request, query="INSERT INTO some_table VALUES (1), (2), (3)")

    result = query.execute()

    assert query.finished is True
    assert query.update_type == "INSERT"
    assert query.update_count == 3
    assert query.stats["state"] == "FINISHED"
    # The count row survives draining and the rows stay lazily iterable.
    assert list(result) == [[3]]


@pytest.mark.parametrize("retry_after,expected", [(0, 0), (7, 7), ("0", 0), ("7", 7)])
def test_parse_retry_after_header_delay_seconds(retry_after, expected):
    assert _parse_retry_after_header(retry_after) == expected


@pytest.mark.parametrize("retry_after,expected", [
    ("Fri, 11 Dec 2026 12:00:10 GMT", 10),
    ("Fri, 11 Dec 2026 12:00:00 GMT", 0),
    ("Fri, 11 Dec 2026 11:59:50 GMT", 0),
])
@pytest.mark.usefixtures("frozen_now")
def test_parse_retry_after_header_http_date(retry_after, expected):
    assert _parse_retry_after_header(retry_after) == expected
