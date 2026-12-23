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

function run(mode) {
  const pr = api('');
  if (pr.state !== 'open' || pr.draft || pr.user.login !== 'tttmaximttt' ||
      pr.head.repo?.full_name !== repo || pr.head.sha !== sha ||
      pr.base.ref !== expected.base.ref) {
    return console.log('Skipping stale or ineligible pull request.');
  }
  const reviews = list('/reviews');
  if (reviews.some(r => r.user?.login === 'github-actions[bot]' &&
      r.commit_id === sha && r.body?.includes(marker))) {
    return console.log('This revision has already been reviewed.');
  }
  if (mode === 'prepare') {
    const context = {
      title: pr.title, body: pr.body, base: pr.base.sha, head: sha,
      reviews: reviews.map(r => ({ author: r.user?.login, body: r.body, state: r.state })),
      comments: list('/comments').map(c => ({
        author: c.user?.login, id: c.id, replyTo: c.in_reply_to_id,
        path: c.path, line: c.line, body: c.body, diff: c.diff_hunk
      }))
    };
    fs.writeFileSync('context.json', JSON.stringify(context));
    fs.appendFileSync(process.env.GITHUB_OUTPUT, 'ready=true\n');
    return;
  }
  if (mode !== 'publish') throw Error('Expected prepare or publish');
  const { summary, comments } = read('result.json');
  const valid = s => typeof s === 'string' && s.trim() && s.length <= 65000;
  if (!valid(summary) || !Array.isArray(comments)) throw Error('Invalid review');
  const inline = comments.map(({ path, line, body }) => {
    if (!valid(path) || !Number.isSafeInteger(line) || line < 1 || !valid(body)) {
      throw Error('Invalid inline comment');
    }
    return { path, line, side: 'RIGHT', body };
  });
  const result = api('/reviews', ['--method', 'POST', '--input', '-'], {
    commit_id: sha, event: 'COMMENT', body: summary + '\n\n' + marker, comments: inline
  });
  console.log(result.html_url);
}
run(process.argv[2]);
