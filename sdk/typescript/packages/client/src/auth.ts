export interface AuthProvider {
  readonly authorizationScheme?: string;
  getToken(): Promise<string>;
  onUnauthorized(): Promise<void>;
}

export class CallbackBearerAuthProvider implements AuthProvider {
  readonly authorizationScheme = 'Bearer';

  constructor(private readonly provider: () => string | Promise<string>) {}

  async getToken(): Promise<string> {
    const token = await this.provider();
    if (token.trim().length === 0)
      throw new Error('worker token must not be empty');
    return token;
  }

  async onUnauthorized(): Promise<void> {}
}

export type ApiKeySource = string | (() => string | Promise<string>);

export type ApiKeyAuthProviderOptions = {
  readonly apiKey: ApiKeySource;
  readonly rotate?: () => void | Promise<void>;
};

export class ApiKeyAuthProvider implements AuthProvider {
  readonly authorizationScheme = 'ApiKey';

  constructor(private readonly options: ApiKeyAuthProviderOptions) {}

  async getToken(): Promise<string> {
    const token =
      typeof this.options.apiKey === 'function'
        ? await this.options.apiKey()
        : this.options.apiKey;
    if (token.trim().length === 0) throw new Error('API key must not be empty');
    return token;
  }

  async onUnauthorized(): Promise<void> {
    await this.options.rotate?.();
  }
}

export type OidcPkceAuthorizeContext = {
  readonly codeVerifier: string;
  readonly state: string;
};

export type OidcPkceAuthProviderOptions = {
  readonly authorizationEndpoint: string;
  readonly tokenEndpoint: string;
  readonly clientId: string;
  readonly redirectUri: string;
  readonly scope?: string;
  readonly authorize: (
    url: URL,
    context: OidcPkceAuthorizeContext,
  ) => Promise<string>;
  readonly fetch?: (
    input: RequestInfo | URL,
    init?: RequestInit,
  ) => Promise<Response>;
  readonly now?: () => number;
  readonly refreshSkewMs?: number;
};

type OidcTokenResponse = {
  readonly access_token?: unknown;
  readonly expires_in?: unknown;
};

export class OidcPkceAuthProvider implements AuthProvider {
  readonly authorizationScheme = 'Bearer';
  private readonly fetcher: (
    input: RequestInfo | URL,
    init?: RequestInit,
  ) => Promise<Response>;
  private readonly now: () => number;
  private readonly refreshSkewMs: number;
  private cached: { token: string; expiresAt: number } | undefined;
  private pending: Promise<string> | undefined;

  constructor(private readonly options: OidcPkceAuthProviderOptions) {
    this.fetcher = options.fetch ?? fetch;
    this.now = options.now ?? Date.now;
    this.refreshSkewMs = options.refreshSkewMs ?? 30_000;
    if (!Number.isFinite(this.refreshSkewMs) || this.refreshSkewMs < 0)
      throw new RangeError('OIDC refreshSkewMs must be non-negative');
  }

  async getToken(): Promise<string> {
    if (this.cached && this.cached.expiresAt - this.refreshSkewMs > this.now())
      return this.cached.token;
    if (!this.pending) {
      this.pending = this.acquireToken().finally(() => {
        this.pending = undefined;
      });
    }
    return this.pending;
  }

  async onUnauthorized(): Promise<void> {
    this.cached = undefined;
  }

  private async acquireToken(): Promise<string> {
    const codeVerifier = randomText(32);
    const state = randomText(16);
    const challenge = await codeChallenge(codeVerifier);
    const authorizationUrl = new URL(this.options.authorizationEndpoint);
    authorizationUrl.searchParams.set('response_type', 'code');
    authorizationUrl.searchParams.set('client_id', this.options.clientId);
    authorizationUrl.searchParams.set('redirect_uri', this.options.redirectUri);
    authorizationUrl.searchParams.set('code_challenge', challenge);
    authorizationUrl.searchParams.set('code_challenge_method', 'S256');
    authorizationUrl.searchParams.set('state', state);
    if (this.options.scope !== undefined)
      authorizationUrl.searchParams.set('scope', this.options.scope);
    const code = await this.options.authorize(authorizationUrl, {
      codeVerifier,
      state,
    });
    if (code.trim().length === 0)
      throw new Error('OIDC authorization code is empty');
    const response = await this.fetcher(this.options.tokenEndpoint, {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        grant_type: 'authorization_code',
        code,
        redirect_uri: this.options.redirectUri,
        client_id: this.options.clientId,
        code_verifier: codeVerifier,
      }),
    });
    if (!response.ok)
      throw new Error(
        `OIDC token exchange failed with status ${response.status}`,
      );
    const body = (await response.json()) as OidcTokenResponse;
    if (
      typeof body.access_token !== 'string' ||
      body.access_token.trim().length === 0
    )
      throw new Error('OIDC token response did not contain access_token');
    const expiresIn = Number(body.expires_in);
    if (!Number.isFinite(expiresIn) || expiresIn <= 0)
      throw new Error(
        'OIDC token response did not contain a positive expires_in',
      );
    const expiresAt = this.now() + expiresIn * 1000;
    this.cached = { token: body.access_token, expiresAt };
    return body.access_token;
  }
}

function randomText(bytes: number): string {
  const values = new Uint8Array(bytes);
  globalThis.crypto.getRandomValues(values);
  return base64Url(values);
}

async function codeChallenge(codeVerifier: string): Promise<string> {
  const encoded = new TextEncoder().encode(codeVerifier);
  const digest = await globalThis.crypto.subtle.digest('SHA-256', encoded);
  return base64Url(new Uint8Array(digest));
}

function base64Url(bytes: Uint8Array): string {
  let binary = '';
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary)
    .replaceAll('+', '-')
    .replaceAll('/', '_')
    .replace(/=+$/, '');
}
