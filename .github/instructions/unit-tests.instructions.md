# Unit Tests

- Make tests easy to review: use descriptive names, explicit expected results, and failure diagnostics that identify the scenario. Explain only non-obvious rationale.
- Keep tests concise.
- Extend existing suites and reuse fixtures/helpers. Keep setup proportionate; introduce custom test infrastructure only when existing patterns are insufficient.
- Choose the smallest set of cases that detects meaningful failures in the changed behavior. Prioritize core correctness and consequential error paths; reuse existing coverage.
- Use table-driven tests when cases share setup and assertions and remain individually diagnosable; otherwise use separate tests.
- Test observable behavior rather than private implementation details. Assert meaningful results and expected errors; unexpected exceptions must fail the test.
- For bug fixes, verify that the regression test fails before the fix and passes afterward where feasible.
- Keep ordinary unit tests fast, deterministic, independent, and resource-bounded. Use explicit synchronization rather than sleeps and controlled inputs rather than external services. Use bounded waits that fail with useful diagnostics. Separate timing and stress workloads into suites named with "Timing" and "Stress" respectively, following existing selection conventions.
- Build the affected target and run the smallest relevant suite. Broaden validation when dependencies or failures warrant it; report commands, results, and any validation gaps.
- In C++ CppUnit tests, use START_TEST and END_TEST to convert unexpected HPCC exceptions into test failures. Reuse helpers from testing/unittests/unittests.hpp where applicable.
- Prefer existing interfaces. If test-only access is necessary, guard friend declarations or non-virtual accessors with _USE_CPPUNIT; preserve class layout and production behavior.
