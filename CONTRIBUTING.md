# Contributing

## Before you start

For security concerns, follow the [security policy](SECURITY.md). Keep vulnerability details out of public issues and pull requests.

Open an issue before you propose a change to behavior or the public API. Explain how the problem affects apps that use swift-mitm.

Use Swift tools 6.4 and macOS 26 or later. To run the experimental HTTP/3 listener, use macOS 27 or later.

## Make the change

- Keep each change focused on one problem. Leave the user interface and capture storage to the host app.
- Give each piece of state one owner. Choose the simplest data structure that fits the expected workload.
- Get approval before adding a production dependency. Update `Package.resolved` when you change dependencies.
- Update the [documentation](Documentation/README.md) if you change public behavior, resource limits, lifecycle or security requirements.

## Verify the behavior

Use synthetic traffic and endpoints you control. Keep private keys, credentials, captured payloads and app-specific identifiers out of code, fixtures, logs, issues and pull requests.

Run the relevant checks locally before you open or update a pull request. For a bug fix, reproduce the failure and repeat the same steps after the change.

If you add a test, check behavior an app or peer can observe. Derive the expected result from the protocol or the documented API. Avoid assertions about internal calls or data structures.

## Open a pull request

Target `main`. Link the related issue and explain what changed and why. Report the checks you ran, the expected and actual results, and anything you could not verify.

GitHub Actions builds both library products and reviews dependency changes. It does not run the test suite.

## License

By contributing, you agree that your contribution is licensed under the repository's [MIT License](LICENSE).
