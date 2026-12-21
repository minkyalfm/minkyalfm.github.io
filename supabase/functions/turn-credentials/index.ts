// Metered'тен убактылуу (4 саат) TURN маалыматын берет.
// Туруктуу ачкыч Supabase'тин "Secrets" бөлүмүндө сакталат, браузерге эч качан чыкпайт.
// Керектүү Secrets: METERED_APP (мис. "minkyal"), METERED_SECRET_KEY
const cors = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'content-type, authorization, apikey',
  'Access-Control-Allow-Methods': 'POST, OPTIONS',
};
const json = (b: unknown, s = 200) =>
  new Response(JSON.stringify(b), { status: s, headers: { ...cors, 'Content-Type': 'application/json' } });

Deno.serve(async (req) => {
  if (req.method === 'OPTIONS') return new Response(null, { headers: cors });
  const app = Deno.env.get('METERED_APP'), secret = Deno.env.get('METERED_SECRET_KEY');
  if (!app || !secret) return json({ error: 'not configured' }, 500);
  const r = await fetch(`https://${app}.metered.live/api/v1/turn/credential?secretKey=${encodeURIComponent(secret)}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ expiryInSeconds: 14400, label: 'tmc-call' }),
  });
  if (!r.ok) return json({ error: 'metered failed' }, 502);
  const c = await r.json();
  return json({
    username: c.username,
    credential: c.password,
    urls: [
      'turn:global.relay.metered.ca:80',
      'turn:global.relay.metered.ca:80?transport=tcp',
      'turn:global.relay.metered.ca:443',
      'turns:global.relay.metered.ca:443?transport=tcp',
    ],
  });
});
