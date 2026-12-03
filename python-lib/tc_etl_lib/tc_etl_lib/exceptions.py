#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright 2022 Telefónica Soluciones de Informática y Comunicaciones de España, S.A.U.
#
# This file is part of tc_etl_lib
#
# tc_etl_lib is free software: you can redistribute it and/or
# modify it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# tc_etl_lib is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero
# General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with tc_etl_lib. If not, see http://www.gnu.org/licenses/.

"""
Exceptions handling for Python.
"""

import requests
from typing import Any, Optional

SENSITIVE_HEADERS = frozenset({"x-auth-token", "authorization"})

class FetchError(Exception):
    """
    FetchError encapsulates all parameters of an HTTP request and the erroneous response.
    """

    response: requests.Response
    method: str
    url: str
    params: Optional[Any] = None
    headers: Optional[Any] = None
    body: Optional[Any] = None

    def __init__(self, response: requests.Response, method: str, url: str, params: Optional[Any] = None, headers: Optional[Any] = None, body: Optional[Any] = None):
        """Constructor for FetchError class."""
        self.response = response
        self.method = method
        self.url = url
        self.params = params
        self.headers = headers
        self.body = body

    def _sanitized_headers(self) -> Optional[Any]:
        if isinstance(self.headers, dict):
            return {
                key: "****" if str(key).lower() in SENSITIVE_HEADERS else value
                for key, value in self.headers.items()
            }
        return self.headers

    def __str__(self) -> str:
        return f"Failed to {self.method} {self.url} (headers: {self._sanitized_headers()}, params: {self.params}, body: {self.body}): [{self.response.status_code}] {self.response.text}"