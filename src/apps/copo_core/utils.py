from common.utils.helpers import get_datetime

from .models import AssociatedProfileType, Banner, ProfileType, SequencingCentre
from .profile_type_hooks import get_profile_type_hooks


def get_all_sequencing_centres_for_options():
    scs = SequencingCentre.objects.all()
    return [{"value": s.name, "label": s.label} for s in scs]


def get_all_associated_profile_type_for_options(profile_type=None):
    if profile_type:
        profile_types = ProfileType.objects.filter(type=profile_type)
        if profile_types:
            at = profile_types[0].associated_profile_types.all()
            return [{"value": s.name, "label": s.label} for s in at]
    else:
        return []


# return all profile types for which the user has permission or user is None
def get_all_profile_types_for_options_for_user(user=None):
    group_names = []
    if user:
        group_names = user.groups.filter(name__regex=r'_users$').values_list(
            'name', flat=True
        )
    pts = ProfileType.objects.all()
    return [
        {"value": p.type, "label": p.description}
        for p in pts
        if (not p.is_deprecated)
        and (
            not p.is_permission_required or not user or f"{p.type}_users" in group_names
        )
        and (not user or get_profile_type_hooks(p.type).can_create_profile(user))
    ]


def deactivate_expired_banners():
    for banner in Banner.objects.filter(
        active=True,
        expires_at__isnull=False,
        expires_at__lte=get_datetime(),
    ):
        banner.deactivate_if_expired()
