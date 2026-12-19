// Tiny static server for the e2e page and ../dist (no dependencies).
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(fileURLToPath(import.meta.url), '..', '..');
const types = { '.html': 'text/html', '.js': 'text/javascript', '.map': 'application/json' };

createServer(async (req, res) => {
  const { pathname } = new URL(req.url, 'http://x');
  const rel = pathname === '/' ? '/e2e/page.html' : pathname;
  const file = normalize(join(root, rel));
  if (!file.startsWith(join(root, 'dist')) && !file.startsWith(join(root, 'e2e'))) {
    res.writeHead(404).end();
    return;
  }
  try {
    res.writeHead(200, { 'Content-Type': types[extname(file)] ?? 'application/octet-stream' }).end(await readFile(file));
  } catch {
    res.writeHead(404).end();
  }
}).listen(Number(process.env.PORT ?? 3101));
