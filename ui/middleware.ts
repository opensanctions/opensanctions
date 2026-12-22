import { verify } from './lib/auth';
import { NextRequest, NextResponse } from 'next/server';

// There is deliberately no `config.matcher`: every request needs a login unless
// its path is listed here.
const PUBLIC_PATHS = ['/readyz'];
const PUBLIC_PREFIXES = ['/_next/static/'];

function isPublic(pathname: string): boolean {
  return PUBLIC_PATHS.includes(pathname) ||
    PUBLIC_PREFIXES.some((prefix) => pathname.startsWith(prefix));
}

export default async function middleware(req: NextRequest) {
  if (isPublic(req.nextUrl.pathname)) {
    return NextResponse.next();
  }
  const email = await verify(req.headers);
  if (!email) {
    return new NextResponse(
      '<h1>Error: Unauthorized</h1>',
      { status: 401, headers: { 'Content-Type': 'text/html' } }
    );
  }
  return NextResponse.next()
}
