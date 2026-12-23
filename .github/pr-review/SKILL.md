---
name: pr-review
description: Review a pull request or merge request for correctness and security, post GitHub review comments by default, and summarize the review.
---

Review the specified PR or MR for correctness and security. Leave the branch unchanged. Use any expected behavior and critical rules supplied with the request, such as permissions, tenant isolation, data integrity, and compatibility.

Use the target branch and latest source revision to determine the diff. Read the description and linked requirements. Follow changed code into relevant callers, tests, and configuration.

Look for regressions introduced or made reachable by the change. Check normal use, failure paths, retries, concurrent requests, and compatibility with existing data where relevant. Flag missing tests when they leave a specific regression unguarded.

Trace untrusted inputs and sensitive data across affected trust boundaries. Check authentication, authorization, tenant isolation, input handling, and data exposure where relevant. Support each finding with code evidence and recommend a targeted defensive fix.

After every GitHub PR review, submit a comment-only review before replying in chat, unless the user asks for a private or chat-only review. The user's standing instruction authorizes this posting. For other platforms, post only when the user authorizes it. Before posting, read existing review threads and avoid duplicates. Post one comment per distinct finding on the closest relevant changed line. Include the severity, trigger, affected users or systems, impact, and suggested fix. Include findings that cannot be anchored to the diff in the overall PR or MR review summary with file and line references.

If there are no new actionable findings, post a brief review summary that states the outcome. Submit the review as comments only. Leave approval, change-request, and merge decisions to the maintainers.

Summarize findings in severity order in chat, link to the posted review when available, and state which relevant checks you could not verify. If there are no actionable findings, say so. If posting fails, identify which comments were posted and include any unposted comments with their file and line references.
