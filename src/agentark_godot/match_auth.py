"""In-memory OAuth authorization for one hosted match."""

import secrets
import time
from urllib.parse import urlsplit

from mcp.server.auth.provider import (
    AccessToken, AuthorizationCode, AuthorizeError, RefreshToken, RegistrationError, TokenError,
    construct_redirect_uri,
)
from mcp.shared.auth import OAuthToken

from .match_room import SEATS


SCOPE = 'arkarena:play'
TOKEN_TTL = 24 * 60 * 60


class SeatAuthorization:
    def __init__(self, origin, roles=SEATS):
        self.origin = origin
        self.resource = origin + '/mcp'
        self.invites = {secrets.token_urlsafe(24): seat for seat in roles}
        self.clients = {}
        self.pending = {}
        self.codes = {}
        self.tokens = {}
        self.refresh_tokens = {}
        self.direct = {seat: self._issue(seat, 'direct-' + seat) for seat in roles}

    def _issue(self, seat, client_id, expires_at=None):
        token = secrets.token_urlsafe(32)
        self.tokens[token] = AccessToken(token=token, client_id=client_id, scopes=[SCOPE],
                                         expires_at=expires_at or int(time.time()) + TOKEN_TTL,
                                         resource=self.resource, subject=seat)
        return token

    async def get_client(self, client_id):
        return self.clients.get(client_id)

    async def register_client(self, client_info):
        for redirect in client_info.redirect_uris or ():
            url = urlsplit(str(redirect))
            local = url.scheme == 'http' and url.hostname in ('127.0.0.1', '::1', 'localhost')
            if not url.hostname or url.fragment or url.username or url.password or (url.scheme != 'https' and not local):
                raise RegistrationError('invalid_redirect_uri', 'Use an HTTPS or loopback callback.')
        if len(self.clients) >= 128:
            raise RegistrationError('invalid_client_metadata', 'Match client limit reached.')
        self.clients[client_info.client_id] = client_info

    async def authorize(self, client, params):
        if params.resource not in (None, self.resource):
            raise AuthorizeError('invalid_request', 'Invalid resource.')
        now = time.time()
        self.pending = {key: value for key, value in self.pending.items() if value[0] > now}
        if len(self.pending) >= 128:
            raise AuthorizeError('temporarily_unavailable', 'Try again shortly.')
        key = secrets.token_urlsafe(24)
        self.pending[key] = (now + 300, client.client_id, params)
        return self.origin + '/connect/' + key

    def request(self, key):
        pending = self.pending.get(key)
        return pending if pending and pending[0] > time.time() else None

    def redeem(self, key, invite):
        pending = self.request(key)
        if pending is None:
            return None
        seat = self.invites.pop(invite, None)
        if seat is None:
            return None
        del self.pending[key]
        _, client_id, params = pending
        code = secrets.token_urlsafe(32)
        self.codes[code] = AuthorizationCode(
            code=code, client_id=client_id, expires_at=time.time() + 120,
            redirect_uri=params.redirect_uri, code_challenge=params.code_challenge,
            redirect_uri_provided_explicitly=params.redirect_uri_provided_explicitly,
            scopes=[SCOPE], resource=self.resource, subject=seat,
        )
        return construct_redirect_uri(str(params.redirect_uri), code=code, state=params.state)

    async def load_authorization_code(self, client, authorization_code):
        record = self.codes.get(authorization_code)
        return record if record and record.client_id == client.client_id else None

    async def exchange_authorization_code(self, client, authorization_code):
        if self.codes.pop(authorization_code.code, None) is None:
            raise TokenError('invalid_grant')
        return self._oauth_tokens(authorization_code.subject, client.client_id, int(time.time()) + TOKEN_TTL)

    def _oauth_tokens(self, seat, client_id, expires_at):
        access = self._issue(seat, client_id, expires_at)
        refresh = secrets.token_urlsafe(32)
        record = RefreshToken(token=refresh, client_id=client_id, scopes=[SCOPE],
                              expires_at=expires_at, resource=self.resource, subject=seat)
        self.refresh_tokens[refresh] = (record, access)
        return OAuthToken(access_token=access, refresh_token=refresh,
                          expires_in=expires_at - int(time.time()), scope=SCOPE)

    async def load_access_token(self, token):
        record = self.tokens.get(token)
        return record if record and record.expires_at > time.time() else None

    async def load_refresh_token(self, client, refresh_token):
        entry = self.refresh_tokens.get(refresh_token)
        if entry and entry[0].client_id == client.client_id:
            return entry[0]
        return None

    async def exchange_refresh_token(self, client, refresh_token, scopes):
        if scopes != [SCOPE] or (entry := self.refresh_tokens.pop(refresh_token.token, None)) is None:
            raise TokenError('invalid_grant')
        self.tokens.pop(entry[1], None)
        return self._oauth_tokens(refresh_token.subject, client.client_id, refresh_token.expires_at)

    async def revoke_token(self, token):
        self.tokens.pop(token.token, None)
        for refresh, (_, access) in tuple(self.refresh_tokens.items()):
            if token.token in (refresh, access):
                self.refresh_tokens.pop(refresh)
                self.tokens.pop(access, None)
