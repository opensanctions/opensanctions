import { NextRequest } from 'next/server';
import middleware from './middleware';

jest.mock('./lib/auth', () => ({
  verify: jest.fn().mockResolvedValue(null),
}));

describe('middleware', () => {
  it('responds 401 if unauthorised', async () => {
    // Create a mock request with a valid JWT header
    const form = new URLSearchParams({
      dataset: 'test',
      key: 'test',
      accepted: 'true',
      extractedData: '{}',
      accept_and_continue: 'false',
    });
    const req = new NextRequest('http://localhost/api/extraction/save', {
      method: 'POST',
      headers: {
        'content-type': 'application/x-www-form-urlencoded',
        'x-goog-iap-jwt-assertion': 'a.jwt.token',
      },
      body: form,
    } as any);

    const res = await middleware(req);
    expect(res.status).toBe(401);
    const text = await res.text();
    expect(text).toContain('Unauthorized');
  });

  it.each([
    ['/', 401],
    ['/review', 401],
    ['/review/dataset/test/key', 401],
    ['/positions', 401],
    ['/api/translate', 401],
    ['/readyz', 200],
    ['/readyzfoo', 401],
    ['/_next/static/chunks/main.js', 200],
    ['/_next/static/../../review', 401],
  ])('requires a login unless the path is public: %s gives %i', async (path, status) => {
    const res = await middleware(new NextRequest(`http://localhost${path}`));
    expect(res.status).toBe(status);
  });
});
