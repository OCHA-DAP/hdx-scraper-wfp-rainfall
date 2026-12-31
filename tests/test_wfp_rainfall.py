from os.path import join

from hdx.api.utilities.hdx_error_handler import HDXErrorHandler
from hdx.utilities.compare import assert_files_same
from hdx.utilities.dateparse import parse_date
from hdx.utilities.downloader import Download
from hdx.utilities.path import temp_dir
from hdx.utilities.retriever import Retrieve

from hdx.scraper.wfp_rainfall.pipeline import Pipeline


class TestWFPRainfall:
    def test_wfp_rainfall(
        self, configuration, fixtures_dir, input_dir, config_dir, read_dataset
    ):
        with HDXErrorHandler() as error_handler:
            with temp_dir(
                "Test_wfp_rainfall",
                delete_on_success=True,
                delete_on_failure=False,
            ) as tempdir:
                with Download(user_agent="test") as downloader:
                    retriever = Retrieve(
                        downloader=downloader,
                        fallback_dir=tempdir,
                        saved_dir=input_dir,
                        temp_dir=tempdir,
                        save=False,
                        use_saved=True,
                    )
                    wfp_rainfall = Pipeline(
                        configuration,
                        retriever,
                        tempdir,
                        error_handler,
                        parse_date("2025-07-01"),
                    )
                    wfp_rainfall.download_data(["MOZ", "AFG"])
                    dataset = wfp_rainfall.generate_global_dataset()
                    dataset.update_from_yaml(
                        path=join(config_dir, "hdx_dataset_static.yaml")
                    )
                    assert dataset == {
                        "name": "hdx-hapi-rainfall",
                        "title": "HDX HAPI - Climate: Rainfall",
                        "tags": [
                            {
                                "name": "climate-weather",
                                "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                            },
                        ],
                        "groups": [{"name": "world"}],
                        "dataset_date": "[2021-01-01T00:00:00 TO 2025-03-10T23:59:59]",
                        "license_id": "cc-by",
                        "methodology": "Registry",
                        "caveats": "This dataset is refreshed every week, but the source datasets may have different update schedules. Please refer to the [source datasets](https://data.humdata.org/dataset/?dataseries_name=WFP+-+Rainfall+Indicators+at+Subnational+Level) to verify their specific update frequency.",
                        "dataset_source": "Climate Hazards Center UC Santa Barbara & WFP",
                        "package_creator": "HDX Data Systems Team",
                        "private": False,
                        "maintainer": "aa13de36-28c5-47a7-8d0b-6d7c754ba8c8",
                        "owner_org": "hdx-hapi",
                        "data_update_frequency": 14,
                        "notes": "This dataset contains data obtained from the\n[HDX Humanitarian API](https://hapi.humdata.org/) (HDX HAPI),\nwhich provides standardized humanitarian indicators designed\nfor seamless interoperability from multiple sources.\nThe data facilitates automated workflows and visualizations\nto support humanitarian decision making.\nFor more information, please see the HDX HAPI\n[landing page](https://data.humdata.org/hapi)\nand\n[documentation](https://hdx-hapi.readthedocs.io/en/latest/).\n\n"
                        "Warnings typically indicate corrections have been made to\nthe data or show things to look out for. Rows with only warnings\nare considered complete, and are made available via the API.\nErrors usually mean that the data is incomplete or unusable.\nRows with any errors are not present in the API but are included\nhere for transparency.\n\n"
                        "Note that this dataset only contains admin one data for non\nHRP/GHO countries. For all other countries both admin one and two\nare present (where available). For the time being only the current\nyear of rainfall data is included due to the size of the data.\nFor the full set of data, please visit the\n[source datasets](https://data.humdata.org/dataset/?dataseries_name=WFP+-+Rainfall+Indicators+at+Subnational+Level).\n",
                        "subnational": "1",
                        "dataset_preview": "no_preview",
                    }
                    resources = dataset.get_resources()
                    assert len(resources) == 5
                    ytd1_resource = next(
                        r
                        for r in resources
                        if r["name"] == "Global Climate: Rainfall (1 year(s) ago)"
                    )
                    assert ytd1_resource == {
                        "name": "Global Climate: Rainfall (1 year(s) ago)",
                        "description": "Rainfall data (1 year(s) ago) from HDX HAPI, please see [the documentation](https://hdx-hapi.readthedocs.io/en/latest/data_usage_guides/climate/#rainfall) for more information",
                        "p_coded": True,
                        "format": "csv",
                    }
                    assert_files_same(
                        join(fixtures_dir, "hdx_hapi_rainfall_global_1yr.csv"),
                        join(tempdir, "hdx_hapi_rainfall_global_1yr.csv"),
                    )

    def test_pcode_mappings(self, configuration, input_dir):
        with temp_dir("Test_wfp_rainfall_mappings") as tempdir:
            with Download(user_agent="test") as downloader:
                retriever = Retrieve(
                    downloader=downloader,
                    fallback_dir=tempdir,
                    saved_dir=input_dir,
                    temp_dir=tempdir,
                    save=False,
                    use_saved=True,
                )
                pipeline = Pipeline(
                    configuration, retriever, tempdir, None, parse_date("2025-07-01")
                )
                pipeline.get_pcodes()

        # MZ0112 is Mueda in the source but Metarica in the global p-codes
        pcode = pipeline.map_pcode("MOZ", "MZ0112")
        assert pipeline._admins[1].pcode_to_name[pcode] == "Mueda"
        assert pipeline.map_pcode("MOZ", "MZ1112") == ""
        assert pipeline.map_pcode("AFG", "AF01") == "AF01"

        for countryiso3, mappings in configuration["pcode_mappings"].items():
            pcodes = [pcode for pcode in mappings.values() if pcode]
            assert len(pcodes) == len(set(pcodes))
            for source_pcode, pcode in mappings.items():
                if not pcode:
                    continue
                admin = pipeline._admins[0 if len(source_pcode) == 4 else 1]
                assert admin.pcode_to_iso3[pcode] == countryiso3
