# Script injection on /admin and /dashboard (2026-12-23)

Same two holes as in the Kraken follower (fixed there in b5693d0, live 2026-12-23), present in the live HL build 3b54841:
- `POST /api/log-error` needs no login and `/admin` printed its `error_type` and `api_key` raw, on a page that holds the admin password.
- `/dashboard?key=` was written raw into the page script. Now a key with other characters than `A-Za-z0-9_-` is ignored.

30 days of HL HTTP logs show no request to `/api/log-error`. Trading code untouched. The parity branch already escapes `/admin` and takes the
key out of the page altogether; when it is merged, its versions of both pages win.
