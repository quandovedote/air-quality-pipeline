# Run the analyst load test with a report covering the entire archive.
# Reuse the existing timing, simulated users and JSON result recording.
import test_analyst_load as load_test


if __name__ == "__main__":
    # Replace the one-year monthly report with the verified ten-year report.
    # Keep the quarterly, hourly and data-quality reports unchanged.
    load_test.REPORTS = [
        ("013_archive_monthly_comparison.sql", 1440),
        *load_test.REPORTS[1:],
    ]

    # Read the same command-line options and run the existing load tester.
    load_test.main()