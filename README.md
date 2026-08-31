# HTX Exchange Logs → Coralogix

API poller that collects HTX (Huobi) **account / exchange activity** for the last 5 minutes and ships it to Coralogix.

**Cadence:** every **5 minutes**, collect the **last 5 minutes** of activity, then POST to Coralogix.

```
HTX APIs                                   Coralogix Logs API
GET /v1/query/deposit-withdraw        ┐
GET /v1/account/history               ┤
GET /v1/api/c2c/order/history         ┤ →  poller  →  POST /logs/v1/singles
GET /v1/order/matchresults (optional) ┘                   application: htx
GET /v1/order/history      (optional)                     subsystem: exchange-logs
```

Production mode is **cron every 5 minutes** with `--once`. Overlaps are safe because the poller checkpoints event IDs in `state.json`.

HTX does not expose a single account-audit endpoint. This integration polls the official history APIs that cover deposits, withdrawals, wallet transfers (account ledger), C2C orders, and optionally trades/orders.

## APIs used

| Direction | API | Auth |
| --- | --- | --- |
| Pull | HTX `GET /v1/query/deposit-withdraw` (`type=deposit`) | HMAC-SHA256 Signature v2 |
| Pull | HTX `GET /v1/query/deposit-withdraw` (`type=withdraw`) | HMAC-SHA256 Signature v2 |
| Pull | HTX `GET /v1/account/history` (`transact-types=transfer`) | HMAC-SHA256 Signature v2 |
| Pull | HTX `GET /v1/api/c2c/order/history` | HMAC-SHA256 Signature v2 |
| Pull | HTX `GET /v1/order/matchresults` (optional) | HMAC-SHA256 Signature v2, requires `HTX_SYMBOLS` |
| Pull | HTX `GET /v1/order/history` (optional) | HMAC-SHA256 Signature v2 |
| Push | Coralogix `POST https://ingress.<domain>/logs/v1/singles` | Send-Your-Data API key (Bearer) |

Docs: [HTX Open API](https://www.htx.com/en-us/opend/newApiPages/?id=422)

## Prerequisites

- Python 3.10+
- HTX API key with **Read** only  
  HTX → **API Management** → Create API → enable **Read**  
  Do **not** enable Trade or Withdraw
- Restrict the key to the poller host public IP
- Coralogix Send-Your-Data API key  
  Coralogix → **Data Flow → API Keys**
- Coralogix domain (`eu1.coralogix.com`, `coralogix.in`, …)

## Quick start

```bash
cd htx-coralogix

python3 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env
chmod +x run.sh
```

Edit `.env`:

```bash
HTX_API_KEY=...
HTX_API_SECRET=...
HTX_BASE_URL=https://api.huobi.pro
HTX_SOURCES=deposit,withdraw,transfer,c2c

CORALOGIX_SEND_YOUR_DATA_KEY=...
CORALOGIX_DOMAIN=eu1.coralogix.com
CORALOGIX_APPLICATION_NAME=htx
CORALOGIX_SUBSYSTEM_NAME=exchange-logs

POLL_INTERVAL_SECONDS=300
LOOKBACK_MINUTES=5
```

`https://api.htx.com` is an accepted alias for `https://api.huobi.pro`.

### Test one 5-minute window (no ingest)

```bash
python ship_htx_to_coralogix.py --once --dry-run --lookback-minutes 5
```

### Test one 5-minute window (send to Coralogix)

```bash
python ship_htx_to_coralogix.py --once --lookback-minutes 5
```

### Optional in-process loop

```bash
python ship_htx_to_coralogix.py
```

This sleeps `POLL_INTERVAL_SECONDS` (default `300`) between cycles. Prefer cron in production.

## Optional trade / order collection

HTX symbols are lowercase with no separator (`btcusdt`):

```bash
HTX_SOURCES=deposit,withdraw,transfer,c2c,trade,order
HTX_SYMBOLS=btcusdt,ethusdt
```

`trade` requires `HTX_SYMBOLS`. `order` can run without symbols (all pairs, last 48 hours max per request).

Account types used for transfer ledger (from `GET /v1/account/accounts`):

```bash
HTX_ACCOUNT_TYPES=spot
```

## Cron every 5 minutes

### 1. Install on the host

```bash
sudo mkdir -p /opt/htx-coralogix
sudo cp -a htx-coralogix/. /opt/htx-coralogix
cd /opt/htx-coralogix

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
chmod +x run.sh
# put real API keys in .env
```

### 2. Confirm a manual run

```bash
/opt/htx-coralogix/run.sh
```

You should see `Done. Total events shipped: N` (N may be `0` if nothing changed in the last 5 minutes).

### 3. Install crontab

```bash
crontab -e
```

Add:

```cron
# HTX exchange logs → Coralogix (last 5 minutes, every 5 minutes)
*/5 * * * * /opt/htx-coralogix/run.sh >> /var/log/htx-coralogix.log 2>&1
```

`run.sh` already passes `--once --lookback-minutes 5`.

```bash
sudo touch /var/log/htx-coralogix.log
sudo chown "$(whoami)" /var/log/htx-coralogix.log
```

### systemd timer alternative (Linux)

`/etc/systemd/system/htx-coralogix.service`:

```ini
[Unit]
Description=Ship HTX exchange logs to Coralogix

[Service]
Type=oneshot
WorkingDirectory=/opt/htx-coralogix
EnvironmentFile=/opt/htx-coralogix/.env
ExecStart=/opt/htx-coralogix/.venv/bin/python ship_htx_to_coralogix.py --once --lookback-minutes 5
```

`/etc/systemd/system/htx-coralogix.timer`:

```ini
[Unit]
Description=Run HTX → Coralogix every 5 minutes

[Timer]
OnCalendar=*:0/5
Persistent=true

[Install]
WantedBy=timers.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now htx-coralogix.timer
```

## How the 5-minute window works

Each run asks HTX for records between **now − 5 minutes** and **now**.

`state.json` stores recent event IDs and the last shipped timestamp per source. Missed cron runs catch up from the last checkpoint. The poller syncs against `GET /v1/common/timestamp`.

HTX account-history queries cannot exceed 1 hour. Long catch-up gaps are fetched in 1-hour chunks. Deposit/withdraw history has no time filter on the API, so the poller pages newest-first and stops once records fall before the lookback window.

## Finding logs in Coralogix

In **Explore** / **Logs**:

- Application: `htx`
- Subsystem: `exchange-logs`

Useful fields inside `text`:

- `event_source`: `htx_deposit`, `htx_withdraw`, `htx_transfer`, `htx_c2c`, `htx_trade`, `htx_order`
- Deposit / withdraw: `currency`, `amount`, `chain`, `tx-hash`, `state`, `address`
- Transfer: `record-id`, `transact-amt`, `transact-type`, `account-id`
- C2C: `orderId`, `state`, `createTime`
- Trade / order: `symbol`, `trade-id` / `id`, `state`

## CLI

```text
python ship_htx_to_coralogix.py --help

--once                  One cycle and exit (use with cron)
--dry-run               Fetch but do not send or save state
--lookback-minutes N    Override LOOKBACK_MINUTES (default 5)
--lookback-hours N      Convenience override
--log-level LEVEL       DEBUG, INFO, WARNING, ERROR
```

## Security

- Never commit `.env`. It is gitignored.
- Use a **read-only** HTX API key. Disable trade and withdraw.
- Restrict the key to the poller IP.
- Rotate keys if they are exposed.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `err-code=api-signature-not-valid` | Wrong key/secret, or host used in the signature does not match `HTX_BASE_URL`. |
| `err-code=api-key-access-denied` | Read permission missing, or host IP not allowlisted. |
| `err-code=api-timestamp-invalid` | Host clock drift. Enable NTP. |
| Transfer returned no accounts | `GET /v1/account/accounts` found no working accounts for `HTX_ACCOUNT_TYPES`. |
| C2C returned empty or unauthorized | No C2C activity in the window, or the key cannot read C2C history. Remove `c2c` from `HTX_SOURCES` if unused. |
| No logs in Coralogix | Wrong `CORALOGIX_DOMAIN`, or Explore time range misses event timestamps. |
| `Missing required environment variable` | `.env` missing in the cron working directory. |

## License

Use and modify freely for your organization.
