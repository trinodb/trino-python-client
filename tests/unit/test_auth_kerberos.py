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
import httpretty
import pytest
import requests

requests_kerberos = pytest.importorskip("requests_kerberos", exc_type=ImportError)

from trino.auth import KerberosAuthentication  # noqa: E402


@httpretty.activate
def test_authentication_kerberos_response_without_mutual_authentication_token():
    # Trino does not send a mutual authentication token when it accepts a request
    httpretty.register_uri(httpretty.GET, "http://coordinator:8080/v1/info", status=200, body="{}")
    session = KerberosAuthentication().set_http_session(requests.Session())

    response = session.get("http://coordinator:8080/v1/info")

    assert response.status_code == 200


def test_authentication_kerberos_explicit_mutual_authentication():
    session = KerberosAuthentication(
        mutual_authentication=KerberosAuthentication.MUTUAL_REQUIRED,
    ).set_http_session(requests.Session())

    assert session.auth.mutual_authentication == requests_kerberos.REQUIRED
