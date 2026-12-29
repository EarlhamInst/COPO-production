# from dal.ena_da import EnaCollection


def iterate_over_attributes(od, data_type):
    # extract key values starting with @ symbols
    # print(data_type)
    out = dict()

    for el in od['ROOT'][data_type]:
        if el.startswith('@'):
            # get key and remove '@'
            value = od['ROOT'][data_type][el]
            key = el[1:]
            out[key] = value
    return out


# -- Deprecated: kept for reference, not used --
"""   deprecated
def get_sample_html_from_details_id(details_id):
    # get related study and sample set
    try:
        #study = EnaStudy.objects.get(collection__id=collection_id)
        #sample_set = EnaSample.objects.filter(ena_study__id=study.id)
        details = EnaCollection().GET(details_id)
        sample_set = details['samples']
    except ObjectDoesNotExist:
        return 'not found'

    out = ''
    #construct output html
    for s in sample_set:
        out += '<tr><td>' + '<a rest_url="' + reverse('rest:get_sample_html', args=[str(s["_id"])]) + '" href="">' + s['Source_Name'] + '</a>' + '</td><td>' + s['Sample_Name'] + '</td><td>' + s['Individual_Name'] + '</td><td>' + s['Description'] + '</td></tr>'
    return out
"""
