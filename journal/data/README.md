# Optional UK-DALE input

Place a user-supplied UK-DALE archive containing the 1 Hz mains readings here as `ukdale.zip`. An extracted directory works too. Use the paths `raw/house_1/mains.dat`, `raw/house_2/mains.dat` and `raw/house_5/mains.dat`. See [the dataset author's page](https://jack-kelly.com/data/) for access, attribution and licensing. Keep private data outside Git.

From the repository root run `python3 journal/run.py prepare --days 28`. The loader takes the first requested elapsed days per house, reads Unix time and active power (columns 1 and 2), and reports actual duration, duplicate timestamps, gaps and checksums. The last duplicate wins. Verify the generated `ukdale/house_*.json` files for coverage before making claims. Run `python3 journal/run.py offline --dataset ukdale` for the chronological comparison. Live runs select this data with the same dataset flag.
