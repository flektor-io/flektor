# Remote client scenarios

`scenarios.json` describes what any remote client must observe, without a reference to a programming
language. `remote_client.py` runs it with the Python standard library only. It is a private pilot for
[RFC SDK-15](../../../docs/RFC/RFC-SDK-15-remote-clients-workers.md), not a supported client: it calls
`ControlService`, which is not a public contract.

Start a server on the loopback address, set its token, and run the scenarios:

```sh
export FLEKTOR_TOKEN='<the token of the test server>'
FLEKTOR_ORGANIZATION=acme flektor-server &
python3 scripts/conformance/clients/remote_client.py --organization acme
```

The command prints one line for each scenario and exits with 1 if one of them fails. It registers the
shared order workflow, so use a disposable server.
