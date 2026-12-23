'use strict';
const fs = require('node:fs');
const { execFileSync } = require('node:child_process');
const read = file => JSON.parse(fs.readFileSync(file, 'utf8'));
const repo = process.env.GITHUB_REPOSITORY;
const expected = read(process.env.GITHUB_EVENT_PATH).pull_request;
const endpoint = `repos/${repo}/pulls/${expected.number}`;
const sha = expected.head.sha;
const marker = `<!-- pr-review:${sha} -->`;

function api(path, args = [], data) {
  return JSON.parse(execFileSync('gh', ['api', endpoint + path, ...args], {
    input: JSON.stringify(data), encoding: 'utf8', maxBuffer: 64 * 1024 * 1024
  }));
}
const list = path => api(path + '?per_page=100', ['--paginate', '--slurp']).flat();

const isBot = r => r.user?.login === 'github-actions[bot]';
const blocked = '<!-- pr-review:blocked -->';
const eligible = pr => pr.state === 'open' && !pr.draft &&
  pr.user.login === 'tttmaximttt' && pr.head.repo?.full_name === repo &&
  pr.head.sha === sha && pr.base.ref === expected.base.ref;
const current = pr => eligible(pr) && pr.base.sha === process.env.REVIEW_BASE;
const approved = r => isBot(r) && r.commit_id === sha && r.state === 'APPROVED';
const blockedIds = reviews => reviews.filter(r => isBot(r) &&
  r.body?.trimEnd().endsWith(blocked)).map(r => r.id);

function post(event, body, comments = []) {
  const result = api('/reviews', ['--method', 'POST', '--input', '-'], {
    commit_id: sha, event, body, comments
  });
  console.log(result.html_url);
}

async function run(mode) {
  const pr = api('');
  if (!eligible(pr) || (mode === 'publish' && !current(pr))) {
    return console.log('Skipping stale or ineligible pull request.');
  }
  const reviews = list('/reviews');
  const clean = `<!-- pr-review:clean:${pr.base.sha} -->`;
  const prior = [...reviews].reverse().find(r => isBot(r) && r.commit_id === sha && r.body?.includes(marker));
  if (prior && (!prior.body.trimEnd().endsWith(clean) || reviews.some(approved))) {
    return console.log('This revision has already been reviewed.');
  }
  if (mode === 'prepare') {
    const context = {
      title: pr.title, body: pr.body, base: pr.base.sha, head: sha,
      blockedReviewIds: blockedIds(reviews),
      reviews: reviews.map(r => ({
        id: r.id, author: r.user?.login, body: r.body, state: r.state
      })),
      comments: list('/comments').map(c => ({
        author: c.user?.login, id: c.id, reviewId: c.pull_request_review_id,
        replyTo: c.in_reply_to_id, path: c.path, line: c.line, body: c.body, diff: c.diff_hunk
      }))
    };
    fs.writeFileSync('context.json', JSON.stringify(context));
    fs.appendFileSync(process.env.GITHUB_OUTPUT, `base=${pr.base.sha}\nready=true\n`);
    return;
  }
  if (mode !== 'publish') throw Error('Expected prepare or publish');
  const { summary, comments, verdict, verified } = read('result.json');
  const valid = s => typeof s === 'string' && s.trim() && s.length <= 64000;
  if (!valid(summary) || !Array.isArray(comments) ||
      !['clean', 'blocked', 'incomplete'].includes(verdict) ||
      !Array.isArray(verified) || !verified.every(Number.isSafeInteger)) {
    throw Error('Invalid review');
  }
  const inline = comments.map(({ path, line, body }) => {
    if (!valid(path) || !Number.isSafeInteger(line) || line < 1 || !valid(body)) {
      throw Error('Invalid inline comment');
    }
    return { path, line, side: 'RIGHT', body };
  });
  const verifiedAll = rows => blockedIds(rows).every(id => verified.includes(id));
  const actionable = verdict === 'blocked' || inline.length > 0;
  const canApprove = verdict === 'clean' && !actionable && verifiedAll(reviews);
  const status = actionable ? blocked : canApprove ? clean : '<!-- pr-review:incomplete -->';
  if (!prior || !canApprove) post('COMMENT', [summary, marker, status].join('\n\n'), inline);
  if (!canApprove) {
    // Withdraw only this workflow's previous approval, never a maintainer's.
    const previous = [...reviews].reverse().find(r => isBot(r) &&
      ['APPROVED', 'CHANGES_REQUESTED', 'DISMISSED'].includes(r.state));
    if (previous?.state === 'APPROVED' && previous.commit_id !== sha &&
        previous.body?.endsWith('<!-- pr-review:approved -->') && current(api(''))) {
      api('/reviews/' + previous.id + '/dismissals', ['--method', 'PUT', '--input', '-'], {
        message: 'The current revision has not passed automated review.'
      });
    }
    return;
  }

  const latest = list('/reviews');
  if (latest.some(approved) || !verifiedAll(latest)) return;
  for (let attempt = 0; attempt < 4; attempt++) {
    const fresh = api('');
    if (!current(fresh) || fresh.mergeable === false) return;
    if (fresh.mergeable === true) {
      post('APPROVE', 'No outstanding findings in the automated review.\n\n<!-- pr-review:approved -->');
      return;
    }
    await new Promise(resolve => setTimeout(resolve, 1500));
  }
  throw Error('Mergeability still unknown. Rerun to retry approval.');
}
run(process.argv[2]).catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
