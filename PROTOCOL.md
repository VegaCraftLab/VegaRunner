# Protocol v1

Example agents envelope (replace ID, nonce and times with fresh values before use):

```json
{"version":1,"id":"b154529a-45ee-484f-8eb1-5064445b40fb","agent":"Agent-03","project":"demo","operation":"ping","params":{"nonce":"0123456789abcdef0123456789abcdef"},"created_at":"2026-01-01T12:00:00Z","expires_at":"2026-01-01T12:30:00Z"}
```

Write atomically to Agent-03/Tasks/<id>.json. After two stable observations at least 30 seconds apart, the runner reserves the ID and executes one allowlisted operation. Read the resulting file at the receiving route's Reports/<id>.json. Verify the ID, code, operation, nonce, project and recipient before acknowledging. Write to the recipient's Acks/<id>.json with `{"id":"<id>","agent":"<recipient>","receipt":"<receipt from report>"}`. Busy flags in the state directory are explicit. ChatGPT/Codex routes can fall back to each other before the recipient is fixed; all other routes wait for their own folders. A later route change does not retarget a published result.

For UUID mode, omit agent and project. For single mode, omit agent and project, add `ack` equal to the previous report's receipt (null only for a new mailbox); write Tasks/Task.json and read Reports/Report.json. Maintain one sender only. Wait for the previous result and verify it before advancing.

Keep request files private, write atomically, maintain a fresh UUID per logical operation, do not modify IDs to retry, and preserve the ledger across restarts.
