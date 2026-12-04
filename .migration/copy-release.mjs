import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream, openAsBlob } from 'node:fs';
import { readFile, stat, unlink, appendFile } from 'node:fs/promises';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import path from 'node:path';

const inventory = JSON.parse(await readFile(new URL('./releases.json', import.meta.url), 'utf8'));
const source = inventory.find(r => r.tag_name === process.argv[2]);
if (!source || !/^v\d+\.\d+\.\d+$/.test(source.tag_name)) throw Error('Unknown release');
const repository = process.env.GITHUB_REPOSITORY;
const token = process.env.GITHUB_TOKEN;
if (!repository || !token) throw Error('GitHub Actions repository token is required');
const headers = { Authorization: `Bearer ${token}`, Accept: 'application/vnd.github+json', 'X-GitHub-Api-Version': '2022-11-28', 'User-Agent': 'AD-Voice-Release-Migration' };
const base = `https://api.github.com/repos/${repository}`;
const request = async (url, options = {}) => {
  const result = await fetch(url, { ...options, redirect: 'error', headers: { ...headers, ...options.headers }, signal: AbortSignal.timeout(120_000) });
  if (!result.ok) throw Error(`GitHub HTTP ${result.status}: ${url}`);
  return result.json();
};
const write = (url, method, body) => request(url, { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
let lookup = await fetch(`${base}/releases/tags/${source.tag_name}`, { headers, redirect: 'error', signal: AbortSignal.timeout(30_000) });
let release;
if (lookup.ok) release = await lookup.json();
else if (lookup.status === 404) release = await write(`${base}/releases`, 'POST', { tag_name: source.tag_name, target_commitish: 'main', name: source.name, body: source.body, draft: true, prerelease: source.prerelease, make_latest: 'false' });
else throw Error(`Release lookup HTTP ${lookup.status}`);
for (const asset of source.assets) {
  const existing = release.assets.find(a => a.name === asset.name);
  if (existing) {
    if (existing.state !== 'uploaded' || existing.size !== asset.size || existing.digest !== asset.digest) throw Error(`Existing asset mismatch: ${asset.name}`);
    console.log(`Verified existing ${source.tag_name}/${asset.name}: ${asset.digest}`);
    continue;
  }
  if (path.basename(asset.name) !== asset.name || !/^sha256:[0-9a-f]{64}$/.test(asset.digest)) throw Error('Invalid asset metadata');
  const file = path.join(process.env.RUNNER_TEMP, `${asset.id}-${asset.name}`);
  for (let attempt = 0; ; attempt++) {
    try {
      // Source releases are public: no authentication is sent to source or download hosts.
      const response = await fetch(asset.browser_download_url, { signal: AbortSignal.timeout(900_000) });
      if (!response.ok) throw Error(`Download HTTP ${response.status}`);
      await pipeline(Readable.fromWeb(response.body), createWriteStream(file));
      break;
    } catch (error) {
      if (attempt === 3) throw error;
      await new Promise(resolve => setTimeout(resolve, 2000));
    }
  }
  const hash = createHash('sha256');
  for await (const bytes of createReadStream(file)) hash.update(bytes);
  const actual = `sha256:${hash.digest('hex')}`;
  if ((await stat(file)).size !== asset.size || actual !== asset.digest) throw Error(`Downloaded bytes mismatch: ${asset.name}`);
  const url = new URL(`https://uploads.github.com/repos/${repository}/releases/${release.id}/assets`);
  url.searchParams.set('name', asset.name);
  if (asset.label) url.searchParams.set('label', asset.label);
  const response = await fetch(url, { method: 'POST', redirect: 'error', headers: { ...headers, 'Content-Type': asset.content_type || 'application/octet-stream', 'Content-Length': String(asset.size) }, body: await openAsBlob(file), signal: AbortSignal.timeout(900_000) });
  if (!response.ok) throw Error(`Upload HTTP ${response.status}: ${asset.name}`);
  let uploaded = await response.json();
  for (let attempt = 0; !uploaded.digest && attempt < 10; attempt++) {
    await new Promise(resolve => setTimeout(resolve, 2000));
    uploaded = await request(`${base}/releases/assets/${uploaded.id}`);
  }
  if (uploaded.digest !== actual || uploaded.size !== asset.size || uploaded.state !== 'uploaded') throw Error(`Uploaded bytes mismatch: ${asset.name}`);
  await unlink(file);
  console.log(`Verified ${source.tag_name}/${asset.name}: ${uploaded.size} bytes, ${actual}`);
}
await write(`${base}/releases/${release.id}`, 'PATCH', { draft: source.draft, make_latest: source.tag_name === 'v1.1.52' ? 'true' : 'false' });
if (process.env.GITHUB_STEP_SUMMARY) await appendFile(process.env.GITHUB_STEP_SUMMARY, `Verified ${source.tag_name}: ${source.assets.length} assets. Original names, sizes and SHA-256 digests preserved.\n`);
