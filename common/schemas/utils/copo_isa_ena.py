import re


# import src.apps.copo_core.templatetags.html_tags as htags
from common.schemas.utils import data_utils as d_utils
from common.utils import helpers


class ISAHelpers:
    def namespace(self, element):
        match = re.search(r'\{(.+)\}', element.tag)
        return match.group(1) if match else ''

    def get_schema_key_type(self, fragment):
        json_type = "string"
        keywords = ["anyOf", "allOf", "oneOf"]

        if isinstance(fragment, dict):
            if "type" in fragment:
                json_type = fragment["type"]
            elif "$ref" in fragment:
                json_type = "object"
            else:
                for kw in keywords:
                    if kw in fragment:
                        kw_type = fragment[kw]
                        if len(kw_type) > 0:
                            kw_type = kw_type[0]
                            if isinstance(kw_type, dict):
                                if "type" in kw_type:
                                    json_type = kw_type["type"]
                                    break

        return helpers.default_jsontype(json_type)

    def resolve_schema_key(
        self, schema_dict=dict(), schema_field=str(), component=str(), record=dict()
    ):
        """
        function resolve schema attributes, making sure the provided record conforms to the specification of the schema
        NB: this function assumes the schema_dict is JSON Schema compliant
        :param schema_dict: schema 'properties' that informs the record resolution. must be JSON Schema compliant!
        :param schema_field: field to be resolved to
        :param component: e.g., publication, source, sample
        :param record: associated record to component
        :return: resolved_value: value of schema_field resolved
        """

        copo_schema = d_utils.get_copo_schema(component)
        isa_schema = d_utils.get_db_json_schema(component)
        default_value = self.get_schema_key_type(isa_schema.get(schema_field, dict()))
        resolved_value = default_value

        if schema_field == "@id":
            schema_dict[schema_field] = ISAHelpers().get_id_field(component, record)
            return schema_dict
        else:
            for f in copo_schema:
                if schema_field == f["versions"][-1]:
                    # the field known and stored in COPO
                    static_id = f["id"].split(".")[-1]
                    resolved_value = record.get(static_id)

                    # handle object type fields e.g., ontology term, comment
                    if resolved_value:
                        object_type_control = d_utils.object_type_control_map().get(
                            f["control"].lower(), str()
                        )
                        if object_type_control:
                            if f["type"] == "array":
                                for indx, val_dict in enumerate(resolved_value):
                                    isa_schema_2 = d_utils.get_db_json_schema(
                                        object_type_control
                                    )
                                    for k_2 in isa_schema_2:
                                        isa_schema_2 = ISAHelpers().resolve_schema_key(
                                            isa_schema_2,
                                            k_2,
                                            object_type_control,
                                            val_dict,
                                        )
                                    resolved_value[indx] = isa_schema_2
                            else:
                                isa_schema = d_utils.get_db_json_schema(
                                    object_type_control
                                )
                                for k in isa_schema:
                                    isa_schema = ISAHelpers().resolve_schema_key(
                                        isa_schema,
                                        k,
                                        object_type_control,
                                        resolved_value,
                                    )

                                resolved_value = isa_schema
            schema_dict[schema_field] = (
                resolved_value if resolved_value else default_value
            )

            return schema_dict

    def get_id_field(self, component, record=dict()):
        _id = str(record.get("_id", str()))
        name = str(record.get("name", str())).lower()

        id_dict = dict(
            publication="#" + component + "/" + _id,
            person="#" + component + "/" + _id,
            sample="#" + component + "/" + name,
            source="#" + component + "/" + name,
            material="#" + component + "/" + name,
            investigation="#" + component + "/" + name,
            ontology_annotation=str(),
            study="#" + component + "/" + name,
            assay="#" + component + "/" + name,
            protocol="#" + component + "/" + name,
            parameter="#" + component + "/" + name,
            characteristic_category="#" + component + "/" + name,
            unit="#" + component + "/" + name,
            factor="#" + component + "/" + name,
            process="#" + component + "/" + name,
            datafile="#" + "data/rawdatafile" + "-" + name,
            ontology_source_reference=str(),
        )

        return id_dict.get(component, str())
