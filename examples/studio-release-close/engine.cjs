const fs = require('node:fs');

const slug = 'wakoba-release-closure';
const header = 'x-wakoba-delivery-id';
const prompt = [
  'Wakoba verified this backend release issue is closed. Use workspace/bin/daniel_loop.py with the release-closed action and the repository and issue number in the payload.',
  'Read the issue in GitHub first. For a title ending in [Wakoba delivery test], acknowledge this receipt only and exit. For a real closure, resume only work explicitly waiting on this release.',
  'Recheck current merge eligibility. Follow all existing production release controls and approvals.',
].join(' ');

async function main() {
  const request = JSON.parse(fs.readFileSync(0, 'utf8'));
  const { agent, operation, method, path, payload } = request;
  if (!/^[a-z0-9]{12,64}$/.test(agent)) throw new Error();
  const root = '/agents/' + agent;
  const trigger = root + '/triggers/' + slug;
  const requestEngine = async (verb, route, data) => {
    const response = await fetch('http://engine:3000' + route, {
      method: verb,
      headers: {
        Authorization: 'Bearer ' + process.env.RERUN_ENGINE_API_KEY,
        'Content-Type': 'application/json',
      },
      body: data && JSON.stringify(data),
      redirect: 'error',
      signal: AbortSignal.timeout(18_000),
    });
    return [response.status, await response.json()];
  };
  const safeTrigger = ({ slug, enabled, methods, deliveryHeader, fireCount }) =>
    ({ slug, enabled, methods, deliveryHeader, fireCount });
  const correctTrigger = (value) =>
    value.slug === slug && value.body === prompt && value.deliveryHeader === header &&
    value.methods?.length === 1 && value.methods[0] === 'POST';
  let status, value;
  if (operation === 'install') {
    [status, value] = await requestEngine('GET', trigger);
    if (status === 404) {
      [status, value] = await requestEngine('POST', root + '/triggers', {
        name: 'Wakoba release closure',
        body: prompt,
        methods: ['POST'],
        deliveryHeader: header,
        enabled: true,
      });
    }
    if (![200, 201].includes(status) || !correctTrigger(value)) throw new Error();
    value = safeTrigger(value);
  } else if (method === 'GET' && path === '/' + agent) {
    [status, value] = await requestEngine('GET', root);
    if (status !== 200 || value.id !== agent || !/^daniel$/i.test(value.config?.name ?? value.name ?? '')) throw new Error();
    value = { id: value.id, config: { enabled: value.config?.enabled } };
  } else if (method === 'GET' && path === trigger.slice('/agents'.length)) {
    [status, value] = await requestEngine('GET', trigger);
    if (status !== 200 || !correctTrigger(value)) throw new Error();
    value = safeTrigger(value);
  } else if (method === 'GET' && path?.match(new RegExp('^/' + agent + '/runs/[a-z0-9]{12,64}$'))) {
    [status, value] = await requestEngine('GET', '/agents' + path);
    if (status !== 200 || value.agentId !== agent || value.triggerSlug !== slug) throw new Error();
    const { id, agentId, triggerSlug, status: runStatus, startedAt, finishedAt } = value;
    value = { id, agentId, triggerSlug, status: runStatus, startedAt, finishedAt };
  } else if (method === 'POST' && path === trigger.slice('/agents'.length) + '/fire') {
    [status, value] = await requestEngine('GET', trigger);
    if (status !== 200 || value.enabled !== true || !correctTrigger(value)) throw new Error();
    const deliveryId = payload?.headers?.[header];
    const event = JSON.parse(payload.body);
    if (!/^del_[0-9a-f]{32}$/.test(deliveryId) || event.delivery_id !== deliveryId ||
        event.external_id !== agent || event.event?.type !== 'github.release.closed' ||
        event.event?.data?.repository !== 'rajeshkw0dev/tradingbot-backend') throw new Error();
    // The credential stays inside Rerun. Only pass facts needed to continue the work.
    const { repository, issue_number, closed_at } = event.event.data;
    if (!Number.isSafeInteger(issue_number) || issue_number < 1 ||
        !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/.test(closed_at)) throw new Error();
    const body = JSON.stringify({ repository, issue_number, closed_at });
    [status, value] = await requestEngine('POST', trigger + '/fire', {
      token: value.token,
      method: 'POST',
      contentType: 'application/json',
      body,
      bodyBytes: Buffer.byteLength(body),
      headers: { [header]: deliveryId },
    });
    const { runId, sessionId, triggerSlug, held, duplicate } = value;
    value = { runId, sessionId, triggerSlug, held, duplicate };
  } else {
    throw new Error();
  }
  console.log(JSON.stringify({ status, value }));
}

main().catch(() => { process.exitCode = 1; });
