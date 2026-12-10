import pandas as pd
from django.conf import settings

from common.validators.validator import Validator

from .validation_messages import MESSAGES

lg = settings.LOGGER


class ForeignKeyValidator(Validator):
    def validate(self):
        schemas = self.kwargs.get("schemas", {})
        identifier_map = {}
        foreignkey_map = {}
        for component, schema in schemas.items():
            for key, field in schema.items():
                field["term_name"] = key
            schema_df = pd.DataFrame.from_records(list(schema.values()))
            identifier_df = schema_df.loc[schema_df['identifier'], 'term_name']
            if not identifier_df.empty:
                identifier_map[component] = identifier_df.iloc[0]

            referenced_components = schema_df["referenced_component"].unique()
            foreignkey_map[component] = []
            for referenced_component in referenced_components:
                if pd.isna(referenced_component):
                    continue
                df = schema_df.loc[
                    schema_df["referenced_component"] == referenced_component,
                    'term_name',
                ]
                # it won't happen
                if df.empty:
                    self.errors.append(
                        "Sheet <strong>"
                        + component
                        + "</strong>: Referenced component: '"
                        + referenced_component
                        + "' is missing"
                    )
                    self.flag = False
                foreign_key = df.iloc[0]
                foreignkey_map[component].append(
                    {
                        "referenced_component": referenced_component,
                        "foreign_key": foreign_key,
                    }
                )

        for component, df in self.data.items():
            for referenced_component_dict in foreignkey_map[component]:
                if (
                    referenced_component_dict["referenced_component"]
                    and referenced_component_dict["referenced_component"]
                    not in self.data.keys()
                ):
                    self.errors.append(
                        "Sheet <strong>"
                        + component
                        + "</strong>: Referenced component: '"
                        + referenced_component_dict["referenced_component"]
                        + "' is missing"
                    )
                    self.flag = False
                else:
                    component_schema = schemas.get(component, {})

                    for index, row in df.iterrows():
                        foreign_key = referenced_component_dict["foreign_key"]
                        referenced_component = referenced_component_dict[
                            "referenced_component"
                        ]

                        if (
                            referenced_component
                            and row[foreign_key]
                            and row[foreign_key]
                            not in self.data[referenced_component][
                                identifier_map[referenced_component]
                            ].values
                        ):
                            label_for_foreign_key = component_schema.get(
                                foreign_key, {}
                            ).get("term_label", foreign_key)
                            referenced_component_schema = schemas.get(
                                referenced_component, {}
                            )
                            label_for_reference_column = (
                                referenced_component_schema.get(
                                    identifier_map[referenced_component], {}
                                ).get(
                                    "term_label", identifier_map[referenced_component]
                                )
                            )

                            error_msg = MESSAGES["missing_referenced_value"].format(
                                component=component,
                                invalid_value=row[foreign_key],
                                column_name=label_for_foreign_key,
                                line_no=index + self.first_data_line_no,
                                referenced_component=referenced_component,
                                reference_column_name=label_for_reference_column,
                            )
                            self.errors.append(error_msg)
                            self.flag = False

        return self.errors, self.warnings, self.flag
