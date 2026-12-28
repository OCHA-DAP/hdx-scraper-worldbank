from typing import ClassVar


class CountriesData:
    country: ClassVar[dict] = {"name": "Afghanistan", "iso3": "AFG", "iso2": "AF"}
    madeupcountry: ClassVar[dict] = {"name": "XCountry", "iso3": "XYZ", "iso2": "XY"}

    countries = (
        {
            "id": "AFG",
            "iso2Code": "AF",
            "name": "Afghanistan",
            "region": {"id": "SAS", "iso2code": "8S", "value": "South Asia"},
            "adminregion": {"id": "SAS", "iso2code": "8S", "value": "South Asia"},
            "incomeLevel": {"id": "LIC", "iso2code": "XM", "value": "Low income"},
            "lendingType": {"id": "IDX", "iso2code": "XI", "value": "IDA"},
            "capitalCity": "Kabul",
            "longitude": "69.1761",
            "latitude": "34.5228",
        },
        {
            "id": "AFR",
            "iso2Code": "A9",
            "name": "Africa",
            "region": {"id": "NA", "iso2code": "NA", "value": "Aggregates"},
            "adminregion": {"id": "", "iso2code": "", "value": ""},
            "incomeLevel": {"id": "NA", "iso2code": "NA", "value": "Aggregates"},
            "lendingType": {"id": "", "iso2code": "", "value": "Aggregates"},
            "capitalCity": "",
            "longitude": "",
            "latitude": "",
        },
    )
