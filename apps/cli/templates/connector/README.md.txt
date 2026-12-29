# @PACKAGE_ID@

A Flektor connector that runs in its own process.

1. Build the executable: `cargo build --release`
2. Run the fixtures in `fixtures/echo.json`: `flektorctl plugin test .`
3. Check the package: `flektorctl plugin validate .`
4. Write a local archive: `flektorctl plugin package . --out dist`

`flektor-plugin.json` declares the permissions that a user must accept. The archive is unsigned.
