import logging
from operator import attrgetter

from django.core.exceptions import ObjectDoesNotExist
from django.db import connection, transaction
from django.dispatch import Signal
from django.utils.translation import gettext_lazy as _
from netaddr import IPNetwork
from openwisp_notifications.signals import notify
from swapper import load_model

from ..signals import subnet_provisioned

logger = logging.getLogger(__name__)

Subnet = load_model("openwisp_ipam", "Subnet")
IpAddress = load_model("openwisp_ipam", "IpAddress")
SubnetDivisionRule = load_model("subnet_division", "SubnetDivisionRule")
SubnetDivisionIndex = load_model("subnet_division", "SubnetDivisionIndex")
VpnClient = load_model("config", "VpnClient")


class BaseSubnetDivisionRuleType(object):
    provision_signal = None
    provision_sender = None
    provision_dispatch_uid = None

    destroyer_signal = None
    destroyer_sender = None
    destroyer_dispatch_uid = None

    organization_id_path = None
    subnet_path = None
    config_path = "config"

    @classmethod
    def validate_rule_type(cls):
        assert issubclass(cls, BaseSubnetDivisionRuleType)

        assert isinstance(cls.provision_signal, Signal)
        assert isinstance(cls.provision_dispatch_uid, str)
        cls.provision_sender = load_model(*cls.provision_sender)

        assert isinstance(cls.destroyer_signal, Signal)
        assert isinstance(cls.destroyer_dispatch_uid, str)
        cls.destroyer_sender = load_model(*cls.destroyer_sender)

        assert isinstance(cls.organization_id_path, str)
        assert isinstance(cls.subnet_path, str)

    @classmethod
    def provision_receiver(cls, instance, **kwargs):
        def _provision_receiver():
            # If any of following operations fail, the database transaction
            # should fail/rollback.

            # This method is also called by "provision_for_existing_objects"
            # which passes the "rule" keyword argument. In such case,
            # provisioning should be only triggered for received rule.
            if "rule" in kwargs:
                rules = [kwargs["rule"]]
            else:
                try:
                    rules = cls.get_subnet_division_rules(instance)
                except (AttributeError, ObjectDoesNotExist):
                    return
            for rule in rules:
                provisioned = cls.create_subnets_ips(instance, rule, **kwargs)
                cls.post_provision_handler(instance, provisioned, **kwargs)
                cls.subnet_provisioned_signal_emitter(instance, provisioned)

        if not cls.should_create_subnets_ips(instance, **kwargs):
            return

        transaction.on_commit(_provision_receiver)

    @classmethod
    def destroyer_receiver(cls, instance, **kwargs):
        cls.destroy_provisioned_subnets_ips(instance, **kwargs)

    @classmethod
    def post_provision_handler(cls, instance, provisioned, **kwargs):
        """
        Hook for post-provisioning actions on subnets and IP addresses.

        This method is intended to be extended by subclasses of rule types
        to perform custom operations after subnets and IPs are provisioned.

        Subnet provisioning is executed asynchronously in Celery workers.
        If the device configuration references variables provided by the
        subnet division rule, the current checksum may have been computed
        using variable names instead of their provisioned values. In such cases,
        `Config.checksum_db` (which tracks persisted configuration changes)
        must be updated to reflect the actual provisioned values, and the
        checksum cache invalidated to avoid stale data.

        :param instance: The object that triggered the provisioning.
        :param provisioned: Dictionary containing provisioned subnets and IPs,
            or None if no provisioning occurred.
        """
        if not provisioned:
            return
        config = cls.get_config(instance)
        config._invalidate_backend_instance_cache()
        current_checksum = config.checksum
        if current_checksum != config.checksum_db:
            # Update checksum using the UPDATE query to avoid sending
            # unnecessary signals that may be triggered by `save()` method.
            config._update_checksum_db(current_checksum)
            config.invalidate_checksum_cache()

    @staticmethod
    def subnet_provisioned_signal_emitter(instance, provisioned):
        subnet_provisioned.send(
            sender=SubnetDivisionRule, instance=instance, provisioned=provisioned
        )

    @classmethod
    def should_create_subnets_ips(cls, instance, **kwargs):
        """
        return a boolean value whether subnets and IPs should
        be provisioned for "instance" object
        """
        raise NotImplementedError()

    @classmethod
    def provision_for_existing_objects(cls, rule_obj):
        """
        Contains logic to trigger provisioning for existing objects
        """
        raise NotImplementedError()

    @classmethod
    def create_subnets_ips(cls, instance, division_rule, **kwargs):
        try:
            config = cls.get_config(instance)
        except (AttributeError, ObjectDoesNotExist):
            return
        generated_indexes = []
        generated_subnets = cls.create_subnets(config, division_rule, generated_indexes)
        generated_ips = cls.create_ips(
            config, division_rule, generated_subnets, generated_indexes
        )
        SubnetDivisionIndex.objects.bulk_create(generated_indexes)
        return {"subnets": generated_subnets, "ip_addresses": generated_ips}

    @classmethod
    def get_organization(cls, instance):
        return attrgetter(cls.organization_id_path)(instance)

    @classmethod
    def get_subnet(cls, instance):
        return attrgetter(cls.subnet_path)(instance)

    @classmethod
    def get_subnet_division_rules(cls, instance):
        rule_type = f"{cls.__module__}.{cls.__name__}"
        organization_id = cls.get_organization(instance)
        subnet = cls.get_subnet(instance)
        return subnet.subnetdivisionrule_set.filter(
            organization_id__in=(organization_id, None),
            type=rule_type,
        ).iterator()

    @classmethod
    def get_config(cls, instance):
        if cls.config_path == "self":
            config = instance
        else:
            config = attrgetter(cls.config_path)(instance)
        # check for real existence in DB to workaround
        # this django-import-export bug:
        # https://github.com/django-import-export/django-import-export/issues/1078
        # TODO: if that issue is ever solved, we can remove this block below
        Config = config._meta.model
        if not Config.objects.filter(pk=config.pk).exists():
            raise ObjectDoesNotExist()
        return config

    @staticmethod
    def get_max_subnet(master_subnet, division_rule):
        # Only PostgreSQL supports ordering queryset using the "subnet"
        # field. If the project is using any other database backend, then
        # "created" field is used for ordering the queryset.
        order_field = "-subnet" if connection.vendor == "postgresql" else "-created"
        try:
            return (
                # Get the highest subnet created for this master_subnet
                Subnet.objects.filter(master_subnet_id=master_subnet.id)
                .order_by(order_field)
                .first()
                .subnet
            )
        except AttributeError:
            # If there is no existing subnet, determine the starting point.
            required_subnet = next(
                IPNetwork(str(master_subnet.subnet)).subnet(
                    prefixlen=division_rule.size
                )
            )
            if division_rule.size == master_subnet.subnet.max_prefixlen:
                return required_subnet
            subnet_obj = Subnet(
                name=f"Reserved Subnet {required_subnet}",
                subnet=str(required_subnet),
                description=_("Automatically generated reserved subnet."),
                master_subnet_id=master_subnet.id,
                organization_id=master_subnet.organization_id,
            )
            subnet_obj.full_clean()
            subnet_obj.save()
            return subnet_obj.subnet

    @staticmethod
    def _notify_out_of_space(config, master_subnet, resource="subnets"):
        notify.send(
            sender=config,
            type="generic_message",
            target=config.device,
            action_object=master_subnet,
            level="error",
            message=_(
                f"Failed to provision {resource} for"
                " [{notification.target}]({notification.target_link})"
            ),
            description=_(
                "The [{notification.action_object}]({notification.action_link})"
                " subnet has run out of space."
            ),
        )
        logger.warning(f"Cannot create more {resource} of {master_subnet}")

    @staticmethod
    def get_available_master_subnet_ips(master_subnet, count, extra_allocated_ips=None):
        allocated_ips = set(
            IpAddress.objects.filter(
                subnet_id__in=master_subnet.get_related_subnet_pks()
            ).values_list("ip_address", flat=True)
        )
        if extra_allocated_ips:
            allocated_ips.update(extra_allocated_ips)
        child_ranges = sorted(
            (int(child.subnet.network_address), int(child.subnet.broadcast_address))
            for child in master_subnet.get_child_subnets().only("subnet").iterator()
        )
        start, end = master_subnet._get_usable_address_range()
        containing_networks = master_subnet._get_containing_networks()
        address_class = master_subnet.subnet._address_class
        selected_ips = []
        range_idx = 0
        addr_int = start
        while addr_int <= end and len(selected_ips) < count:
            while (
                range_idx < len(child_ranges) and child_ranges[range_idx][1] < addr_int
            ):
                range_idx += 1
            if (
                range_idx < len(child_ranges)
                and child_ranges[range_idx][0] <= addr_int <= child_ranges[range_idx][1]
            ):
                addr_int = child_ranges[range_idx][1] + 1
                continue
            addr = address_class(addr_int)
            addr_str = str(addr)
            if addr_str not in allocated_ips and master_subnet._is_ip_usable(
                addr, containing_networks
            ):
                selected_ips.append(addr_str)
            addr_int += 1
        return selected_ips

    @staticmethod
    def create_subnets(config, division_rule, generated_indexes):
        if division_rule.number_of_subnets == 0:
            return []
        master_subnet = division_rule.master_subnet
        # For host-route networks, keep the first subnet reserved
        # (e.g. 10.0.0.0/32 for 10.0.0.0/24) so whitespace allocation skips it.
        if division_rule.size == master_subnet.subnet.max_prefixlen:
            reserved_subnet = str(
                next(
                    IPNetwork(str(master_subnet.subnet)).subnet(
                        prefixlen=division_rule.size
                    )
                )
            )
        else:
            reserved_subnet = None
        BaseSubnetDivisionRuleType.get_max_subnet(master_subnet, division_rule)
        # IPAM forbids an address from being assigned more than once in a subnet
        # hierarchy, including the master subnet and its child subnets.
        allocated_ips = set(
            IpAddress.objects.filter(
                subnet_id__in=master_subnet.get_related_subnet_pks()
            ).values_list("ip_address", flat=True)
        )
        generated_subnets = []
        ip_indexes = BaseSubnetDivisionRuleType.get_ip_indexes(
            next(
                IPNetwork(str(master_subnet.subnet)).subnet(
                    prefixlen=division_rule.size
                )
            ),
            division_rule.number_of_ips,
        )
        for required_subnet in master_subnet.get_available_subnets(
            division_rule.size, ip_indexes=ip_indexes
        ):
            if len(generated_subnets) == division_rule.number_of_subnets:
                break
            if str(required_subnet) == reserved_subnet:
                continue
            subnet_id = len(generated_subnets) + 1
            # Avoid a child subnet when its provisioned addresses would conflict
            # with an existing assignment in the related hierarchy.
            if any(
                str(required_subnet[ip_index]) in allocated_ips
                for ip_index in ip_indexes
            ):
                continue
            subnet_obj = Subnet(
                name=f"{division_rule.label}_subnet{subnet_id}",
                subnet=str(required_subnet),
                description=_(
                    f"Automatically generated using {division_rule.label} rule."
                ),
                master_subnet_id=master_subnet.id,
                organization_id=division_rule.organization_id,
            )
            subnet_obj.full_clean()
            generated_subnets.append(subnet_obj)
            generated_indexes.append(
                SubnetDivisionIndex(
                    keyword=f"{division_rule.label}_subnet{subnet_id}",
                    subnet_id=subnet_obj.id,
                    rule_id=division_rule.id,
                    config=config,
                )
            )
        if len(generated_subnets) < division_rule.number_of_subnets:
            BaseSubnetDivisionRuleType._notify_out_of_space(
                config, master_subnet, resource="subnets"
            )
        Subnet.objects.bulk_create(generated_subnets)
        return generated_subnets

    @staticmethod
    def get_ip_indexes(subnet, number_of_ips):
        number_of_addresses = (
            subnet.num_addresses if hasattr(subnet, "num_addresses") else subnet.size
        )
        # Reserve the first address unless the rule consumes the entire subnet,
        # which is necessary for /32 and /128 subnets.
        if number_of_addresses != number_of_ips:
            return range(1, number_of_ips + 1)
        return range(number_of_ips)

    @staticmethod
    def create_ips(config, division_rule, generated_subnets, generated_indexes):
        generated_ips = []
        if division_rule.number_of_subnets == 0:
            available_ips = BaseSubnetDivisionRuleType.get_available_master_subnet_ips(
                division_rule.master_subnet, division_rule.number_of_ips
            )
            if len(available_ips) < division_rule.number_of_ips:
                BaseSubnetDivisionRuleType._notify_out_of_space(
                    config, division_rule.master_subnet, resource="IP addresses"
                )
                return generated_ips
            for ip_index, ip_addr in enumerate(available_ips, start=1):
                ip_obj = IpAddress(
                    subnet_id=division_rule.master_subnet_id,
                    ip_address=ip_addr,
                )
                ip_obj.full_clean()
                generated_ips.append(ip_obj)
                generated_indexes.append(
                    SubnetDivisionIndex(
                        keyword=f"{division_rule.label}_ip{ip_index}",
                        subnet_id=None,
                        ip_id=ip_obj.id,
                        rule_id=division_rule.id,
                        config=config,
                    )
                )
            IpAddress.objects.bulk_create(generated_ips)
            return generated_ips
        for subnet_obj in generated_subnets:
            # generate IPs and indexes accordingly
            ip_indexes = BaseSubnetDivisionRuleType.get_ip_indexes(
                subnet_obj.subnet, division_rule.number_of_ips
            )
            for ip_index in ip_indexes:
                ip_obj = IpAddress(
                    subnet_id=subnet_obj.id,
                    ip_address=str(subnet_obj.subnet[ip_index]),
                )
                ip_obj.full_clean()
                generated_ips.append(ip_obj)
                # ensure human friendly labels (starting from 1 instead of 0)
                keyword_index = ip_index if ip_indexes.start == 1 else ip_index + 1
                generated_indexes.append(
                    SubnetDivisionIndex(
                        keyword=f"{subnet_obj.name}_ip{keyword_index}",
                        subnet_id=subnet_obj.id,
                        ip_id=ip_obj.id,
                        rule_id=division_rule.id,
                        config=config,
                    )
                )
        IpAddress.objects.bulk_create(generated_ips)
        return generated_ips

    @staticmethod
    def _delete_provisioned_resources(index_queryset):
        # Deleting related subnets automatically deletes related IpAddress
        # and SubnetDivisionIndex objects.
        subnet_ids = list(
            index_queryset.filter(subnet_id__isnull=False).values_list(
                "subnet_id", flat=True
            )
        )
        ip_ids = list(
            index_queryset.filter(
                subnet_id__isnull=True, ip_id__isnull=False
            ).values_list("ip_id", flat=True)
        )
        if subnet_ids:
            Subnet.objects.filter(id__in=subnet_ids).delete()
        if ip_ids:
            IpAddress.objects.filter(id__in=ip_ids).delete()

    @classmethod
    def destroy_provisioned_subnets_ips(cls, instance, **kwargs):
        config = cls.get_config(instance)
        rule_type = f"{cls.__module__}.{cls.__name__}"
        index_qs = config.subnetdivisionindex_set.filter(rule__type=rule_type)
        cls._delete_provisioned_resources(index_qs)
