import { env } from '$env/dynamic/private';
import type { RequestHandler } from './$types';
const proxy: RequestHandler = async ({ request, params, url }) => {
  const target = new URL(
    `/api/${params.path}${url.search}`,
    env.FFF_API_URL ?? 'http://127.0.0.1:3001',
  );
  try {
    return await fetch(target, {
      method: request.method,
      headers: { 'content-type': 'application/json' },
      body: request.method === 'GET' ? undefined : await request.text(),
    });
  } catch {
    return Response.json(
      {
        error:
          'The league server is unavailable. Your pending changes remain saved in this browser.',
      },
      { status: 503 },
    );
  }
};
export const GET = proxy;
export const POST = proxy;
