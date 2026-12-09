// The compose healthcheck: the server is up and answering.
export function GET() {
  return new Response("ok", { headers: { "Cache-Control": "no-store" } });
}
