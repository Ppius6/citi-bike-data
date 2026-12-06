import yaml

from scripts.quality.validator import reference_value_checks


class TestReferenceValueChecks:
    def test_valid_values_come_from_the_reference_seeds(self):
        checks = yaml.safe_load(reference_value_checks())["checks for bronze.trips"]
        valid = {
            next(iter(check)): check[next(iter(check))]["valid values"]
            for check in checks
        }

        assert valid["invalid_count(member_casual) = 0"] == ["casual", "member"]
        assert valid["invalid_count(rideable_type) = 0"] == [
            "classic_bike", "docked_bike", "electric_bike",
        ]
