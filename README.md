# Visualizing Functions

Watch a [Modal](https://modal.com) Function work, live: inputs queue up,
containers start, inputs run.

![The page: a queue of inputs on the left, a grid of containers on the right, and sliders below](screenshot.webp)

This is a personal learning tool, not production software. Deploy it, play with
it for a few minutes, then shut it down. Do not leave it running and do not
share the page: anyone who can reach it can start thousands of containers on
your account.

## Run

```bash
pip install modal
modal setup
modal deploy --strategy recreate viz.py
```

Create a proxy token at <https://modal.com/settings/proxy-auth-tokens>, then:

```bash
export MODAL_PROXY_TOKEN_ID=wk-...
export MODAL_PROXY_TOKEN_SECRET=ws-...
python open.py
```

Open <http://localhost:8765>.

## Stop

```bash
modal app stop visualizing-functions
```
