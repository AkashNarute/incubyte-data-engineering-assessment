from pathlib import Path
from pipeline import run_pipeline, flatten_redemptions

ROOT = Path(__file__).resolve().parents[1]
result = run_pipeline(ROOT / "data")

out = ROOT / "output"
out.mkdir(exist_ok=True)
result.staging.to_csv(out / "staging_members.csv", index=False)
result.rejects.to_csv(out / "rejected_members.csv", index=False)
result.validations.to_csv(out / "validation_results.csv", index=False)

for country, frame in result.country_targets.items():
    frame.to_csv(out / f"members_{country.lower()}.csv", index=False)

redemptions = flatten_redemptions(ROOT / "data" / "redemptions.json")
redemptions.to_csv(out / "redemptions_flat.csv", index=False)

print("Staged rows:", len(result.staging))
print("Rejected rows:", len(result.rejects))
print(result.validations.to_string(index=False))
print("Country target rows:", {k: len(v) for k, v in result.country_targets.items()})
print("Flattened redemption rows:", len(redemptions))
