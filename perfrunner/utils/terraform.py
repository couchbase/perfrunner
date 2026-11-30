#!/usr/bin/env python
import json
import os
import socket
import ssl
from argparse import ArgumentParser, Namespace
from collections import Counter
from ipaddress import IPv4Network
from time import sleep, time
from typing import Optional
from urllib.parse import urlparse
from uuid import uuid4

import requests
from capella.columnar.CapellaAPI import CapellaAPI as CapellaAPIColumnar
from capella.dedicated.CapellaAPI import CapellaAPI as CapellaAPIDedicated
from requests.exceptions import HTTPError

from logger import logger
from perfrunner.helpers.config_files import (
    ClusterAnsibleInventoryFile,
    ConfigFile,
    TimeTrackingFile,
    record_time,
)
from perfrunner.helpers.misc import maybe_atoi, my_public_ip, pretty_dict, run_local_shell_command
from perfrunner.helpers.shell import local
from perfrunner.settings import ClusterSpec, TestConfig

CAPELLA_CREDS_FILE = '.capella_creds'
DATADOG_LINK_TEMPLATE = (
    'https://app.datadoghq.com/logs?'
    'query=status%3Aerror%20%40{}&'
    'cols=host%2Cservice&index=%2A&messageDisplay=inline&stream_sort=time%2Cdesc&viz=stream&'
    'from_ts={}&'
    'to_ts={}&'
    'live=true'
)
SERVICES_CAPELLA_TO_PERFRUNNER = {
    'Data': 'kv',
    'Analytics': 'cbas',
    'Query': 'n1ql',
    'Index': 'index',
    'Search': 'fts',
    'Eventing': 'eventing'
}

SERVICES_PERFRUNNER_TO_CAPELLA = {
    'kv': 'data',
    'cbas': 'analytics',
    'n1ql': 'query',
    'index': 'index',
    'fts': 'search',
    'eventing': 'eventing'
}

AWS_DEFAULT_ZONE = "use1-az1"
AWS_REGIONS_TO_ZONES = {
    # Key:
    #    region: (physical_zone_prefix, physical_zone_numbers, logical_zone_letters)
    #
    # !! Attention:
    #   Logical zones are mapped to physical zones differently in each AWS account.
    #   The physical zone numbers and logical zone letters below DO NOT CORRESPOND.
    "ap-south-1": ("aps1", ["1", "2", "3"], ["a", "b", "c"]),
    "eu-north-1": ("eun1", ["1", "2", "3"], ["a", "b", "c"]),
    "eu-west-3": ("euw3", ["1", "2", "3"], ["a", "b", "c"]),
    "eu-west-2": ("euw2", ["1", "2", "3"], ["a", "b", "c"]),
    "eu-west-1": ("euw1", ["1", "2", "3"], ["a", "b", "c"]),
    "ap-northeast-3": ("apne3", ["1", "2", "3"], ["a", "b", "c"]),
    "ap-northeast-2": ("apne2", ["1", "2", "3", "4"], ["a", "b", "c", "d"]),
    "ap-northeast-1": ("apne1", ["1", "2", "4"], ["a", "c", "d"]),
    "ca-central-1": ("cac1", ["1", "2", "4"], ["a", "b", "d"]),
    "sa-east-1": ("sae1", ["1", "2", "3"], ["a", "b", "c"]),
    "ap-southeast-1": ("apse1", ["1", "2", "3"], ["a", "b", "c"]),
    "ap-southeast-2": ("apse2", ["1", "2", "3"], ["a", "b", "c"]),
    "eu-central-1": ("euc1", ["1", "2", "3"], ["a", "b", "c"]),
    "us-east-1": ("use1", ["1", "2", "3", "4", "5", "6"], ["a", "b", "c", "d", "e", "f"]),
    "us-east-2": ("use2", ["1", "2", "3"], ["a", "b", "c"]),
    "us-west-1": ("usw1", ["1", "3"], ["b", "c"]),
    "us-west-2": ("usw2", ["1", "2", "3", "4"], ["a", "b", "c", "d"]),
}
AWS_PHYSICAL_ZONE_PREFIXES_TO_REGIONS = {
    prefix: region for region, (prefix, _, _) in AWS_REGIONS_TO_ZONES.items()
}
AWS_PHYSICAL_ZONES = {
    f"{prefix}-az{num}" for prefix, nums, _ in AWS_REGIONS_TO_ZONES.values() for num in nums
}
AWS_LOGICAL_ZONES = {
    f"{region}{letter}"
    for region, (_, _, letters) in AWS_REGIONS_TO_ZONES.items()
    for letter in letters
}

GCP_DEFAULT_ZONE = "us-west1-b"
GCP_REGIONS_TO_ZONES = {
    # GCP doesn't have distinct physical and logical zones. All zone names refer to physical zones.
    "us-east1": ["b", "c", "d"],
    "us-east4": ["c", "b", "a"],
    "us-central1": ["c", "a", "f", "b"],
    "us-west1": ["b", "c", "a"],
    "europe-west4": ["a", "b", "c"],
    "europe-west1": ["b", "d", "c"],
    "europe-west3": ["c", "a", "b"],
    "europe-west2": ["c", "b", "a"],
    "asia-east1": ["b", "a", "c"],
    "asia-southeast1": ["b", "a", "c"],
    "asia-northeast1": ["b", "c", "a"],
    "asia-south1": ["c", "b", "a"],
    "australia-southeast1": ["b", "c", "a"],
    "southamerica-east1": ["b", "c", "a"],
    "africa-south1": ["a", "b", "c"],
    "asia-east2": ["a", "b", "c"],
    "asia-northeast2": ["a", "b", "c"],
    "asia-northeast3": ["a", "b", "c"],
    "asia-south2": ["a", "b", "c"],
    "asia-southeast2": ["a", "b", "c"],
    "asia-southeast3": ["a", "b", "c"],
    "australia-southeast2": ["a", "b", "c"],
    "europe-central2": ["a", "b", "c"],
    "europe-north1": ["a", "b", "c"],
    "europe-north2": ["a", "b", "c"],
    "europe-southwest1": ["a", "b", "c"],
    "europe-west10": ["a", "b", "c"],
    "europe-west12": ["a", "b", "c"],
    "europe-west6": ["a", "b", "c"],
    "europe-west8": ["a", "b", "c"],
    "europe-west9": ["a", "b", "c"],
    "me-central1": ["a", "b", "c"],
    "me-central2": ["a", "b", "c"],
    "me-west1": ["a", "b", "c"],
    "northamerica-northeast1": ["a", "b", "c"],
    "northamerica-northeast2": ["a", "b", "c"],
    "northamerica-south1": ["a", "b", "c"],
    "southamerica-west1": ["a", "b", "c"],
    "us-east5": ["a", "b", "c"],
    "us-south1": ["a", "b", "c"],
    "us-west2": ["a", "b", "c"],
    "us-west3": ["a", "b", "c"],
    "us-west4": ["a", "b", "c"],
}
GCP_ZONES = {
    f"{region}-{letter}" for region, letters in GCP_REGIONS_TO_ZONES.items() for letter in letters
}

AZURE_DEFAULT_ZONE = "eastus-az1"
AZURE_REGIONS_TO_ZONES = {"eastus": ["1", "2", "3"], "eastus2": ["1", "2", "3"]}
AZURE_PHYSICAL_ZONES = {
    f"{region}-az{num}" for region, nums in AZURE_REGIONS_TO_ZONES.items() for num in nums
}


def validate_aws_geo(
    region: Optional[str], physical_zone: Optional[str], logical_zone: Optional[str]
) -> tuple[str, Optional[str], Optional[str]]:
    if physical_zone and logical_zone:
        logger.warning(
            "Both physical and logical zones provided for AWS. "
            "Proceeding with physical zone; ignoring logical zone."
        )
        logical_zone = None

    if physical_zone and (physical_zone not in AWS_PHYSICAL_ZONES):
        logger.interrupt(f"Invalid AWS physical zone provided: {physical_zone}")

    if logical_zone and (logical_zone not in AWS_LOGICAL_ZONES):
        logger.interrupt(f"Invalid AWS logical zone provided: {logical_zone}")

    if region:
        if not (zones := AWS_REGIONS_TO_ZONES.get(region)):
            logger.interrupt(f"Invalid AWS region provided: {region}")

        pz_prefix, pz_nums, _ = zones

        if logical_zone:
            if region != logical_zone[:-1]:
                logger.interrupt(
                    f"AWS logical zone '{logical_zone}' does not belong "
                    f"to provided region '{region}'"
                )
        elif physical_zone:
            if not physical_zone.split("-")[0] == pz_prefix:
                logger.interrupt(
                    f"AWS physical zone '{physical_zone}' does not belong "
                    f"to provided region '{region}'"
                )
        else:
            physical_zone = f"{pz_prefix}-az{pz_nums[0]}"
    elif not logical_zone:
        physical_zone = physical_zone or AWS_DEFAULT_ZONE
        region = AWS_PHYSICAL_ZONE_PREFIXES_TO_REGIONS[physical_zone.split("-")[0]]
    else:
        region = logical_zone[:-1]

    return region, physical_zone, logical_zone


def validate_gcp_geo(
    region: Optional[str], physical_zone: Optional[str], logical_zone: Optional[str]
) -> tuple[str, str, None]:
    if logical_zone:
        if physical_zone:
            logger.warning(
                "Both physical and logical zones provided for GCP. "
                "Proceeding with physical zone; ignoring logical zone."
            )
        else:
            logger.warning(
                "Logical zone provided for GCP instead of physical zone. Treating logical zone as "
                "physical zone (GCP doesn't have separate physical and logical zones)."
            )
            physical_zone = logical_zone
        logical_zone = None

    if physical_zone and (physical_zone not in GCP_ZONES):
        logger.interrupt(f"Invalid GCP physical_zone provided: {physical_zone}")

    if region:
        if not (zone_letters := GCP_REGIONS_TO_ZONES.get(region)):
            logger.interrupt(f"Invalid GCP region provided: {region}")

        if physical_zone:
            if region != physical_zone.rsplit("-", 1)[0]:
                logger.interrupt(
                    f"GCP physical zone '{physical_zone}' does not belong "
                    f"to provided region '{region}'"
                )
        else:
            physical_zone = f"{region}-{zone_letters[0]}"
    else:
        physical_zone = physical_zone or GCP_DEFAULT_ZONE
        region = physical_zone[:-2]

    return region, physical_zone, None


def validate_azure_geo(
    region: Optional[str], physical_zone: Optional[str], logical_zone: Optional[str]
) -> tuple[str, Optional[str], Optional[str]]:
    if physical_zone and logical_zone:
        logger.warning(
            "Both physical and logical zones provided for Azure. "
            "Proceeding with physical zone; ignoring logical zone."
        )
        logical_zone = None

    if physical_zone and (physical_zone not in AZURE_PHYSICAL_ZONES):
        logger.interrupt(f"Invalid Azure physical zone provided: {physical_zone}")

    if region:
        if not (zone_nums := AZURE_REGIONS_TO_ZONES.get(region)):
            logger.interrupt(f"Invalid Azure region provided: {region}")

        if logical_zone:
            if logical_zone not in zone_nums:
                logger.interrupt(
                    f"Invalid logical zone provided for Azure region {region}: {logical_zone}"
                )
        elif physical_zone:
            if physical_zone.split("-")[0] != region:
                logger.interrupt(
                    f"Azure physical zone '{physical_zone}' does not belong "
                    f"to provided region '{region}'"
                )
        else:
            physical_zone = f"{region}-az{zone_nums[0]}"
    elif not logical_zone:
        physical_zone = physical_zone or AZURE_DEFAULT_ZONE
        region = physical_zone.split("-")[0]
    else:
        logger.interrupt("Azure logical zone provided without region.")

    return region, physical_zone, logical_zone


def validate_csp_geo(
    csp: str, region: Optional[str], physical_zone: Optional[str], logical_zone: Optional[str]
) -> tuple[str, Optional[str], Optional[str]]:
    csp = csp.lower()
    if csp == "aws":
        return validate_aws_geo(region, physical_zone, logical_zone)
    elif csp == "gcp":
        return validate_gcp_geo(region, physical_zone, logical_zone)
    elif csp == "azure":
        return validate_azure_geo(region, physical_zone, logical_zone)

    logger.interrupt(f"Unsupported CSP provided: {csp}")


def raise_for_status(resp: requests.Response):
    try:
        resp.raise_for_status()
    except HTTPError as e:
        logger.error(f"HTTP Error {resp.status_code}: response content: {resp.content}")
        raise e


def format_datadog_link(cluster_id: str = None, dataplane_id: str = None,
                        database_id: str = None, app_service_id: str = None) -> str:
    filters = [
        f"clusterId%3A{cluster_id}" if cluster_id else None,
        f"dataplaneId%3A{dataplane_id}" if dataplane_id else None,
        f"databaseId%3A{database_id}" if database_id else None,
        f"appServiceId%3A{app_service_id}" if app_service_id else None,
    ]

    filters = [f for f in filters if f]
    filter_string = '%20%40'.join(filters) if filters else ''

    now = time()
    one_hour_ago = now - (60 * 60)

    return DATADOG_LINK_TEMPLATE.format(filter_string, int(one_hour_ago * 1000), int(now * 1000))


class CloudVMDeployer:
    IMAGE_MAP = {
        "aws": {
            "clusters": {
                "x86_64": "perf-server-x86-ubuntu20-2023-07",
                "arm": "perf-server-arm-ubuntu20-2025-05",
                "al2": "perf-server-al_x86-2022-03-us-east",
            },
            "clients": "perf-client-x86-ubuntu20-2023-06-v3",
            "utilities": "perf-broker-us-east",
            "syncgateways": "perf-server-x86-ubuntu20-2023-07",
            "kafka_brokers": "perf-client-x86-ubuntu20-2023-06-v3",
        },
        "gcp": {
            "clusters": {
                "x86_64": "perftest-server-x86-ubuntu20-2023-07",
                "arm": "perftest-server-arm64-ubuntu20-2024-10-v2",
            },
            "clients": "perftest-client-x86-ubuntu20-2024-10",
            "utilities": "perftest-broker-disk-image",
            "syncgateways": "perftest-server-x86-ubuntu20-2023-07",
        },
        "azure": {
            "clusters": {
                "x86_64": "perf-server-x86-ubuntu20-image-def",
                "arm": "perf-server-arm-ubuntu24-image-def",
            },
            "clients": "perf-client-x86-ubuntu20-image-def",
            "utilities": "perf-broker-image-def",
            "syncgateways": "perf-server-x86-ubuntu20-image-def",
        },
    }

    UTILITY_NODE_TYPES = {
        "aws": {"default": "t3a.large"},
        "gcp": {"default": "e2-standard-2"},
        "azure": {"default": "Standard_B2as_v2"},
    }

    def __init__(self, infra_spec: ClusterSpec, options: Namespace):
        self.infra_spec = infra_spec
        self.options = options
        self.os_arch = self.infra_spec.infrastructure_settings.get("os_arch", "x86_64")
        self.csp = self.infra_spec.csp
        self.region = options.region
        self.physical_zone = options.physical_zone
        self.logical_zone = options.logical_zone

        self.uuid = self.infra_spec.infrastructure_settings.get("uuid", uuid4().hex[:6])
        self.infra_spec.config.set("infrastructure", "uuid", self.uuid)

        self.node_list = {
            "clusters": [
                n
                for nodes in self.infra_spec.infrastructure_clusters.values()
                for n in nodes.strip().split()
            ],
            "clients": self.infra_spec.clients,
            "syncgateways": self.infra_spec.sgw_servers,
            "kafka_brokers": self.infra_spec.kafka_servers,
        }

        self.cloud_storage = bool(
            int(self.infra_spec.infrastructure_settings.get('cloud_storage', 0))
        )
        self.selfmanaged_columnar = (
            self.infra_spec.columnar_infrastructure and not self.infra_spec.capella_infrastructure
        )

        if not self.infra_spec.cloud_region and self.region:
            self.infra_spec.config.set("infrastructure", "region", self.region)
            self.infra_spec.update_spec_file()

    def capella_name(self, cluster: str) -> str:
        """Name a Capella resource for the humans reading the Capella UI and Fleet Manager.

        Jenkins passes its BUILD_TAG (job name and build number) as --tag. A spec with more than one
        cluster adds the cluster's label from the spec, so the names stay apart.
        """
        name = self.options.tag or f"perf-{self.uuid}"
        if len(self.infra_spec.config.options("clusters")) > 1:
            name += f"-{cluster}"
        return name

    def deploy(self) -> dict:
        # Configure terraform
        if not self.populate_tfvars():
            return {}

        self.terraform_init(self.csp)
        plan = self.terraform_plan(self.csp)

        # Deploy resources
        self.terraform_apply(self.csp, plan)

        # Get info about deployed resources and update cluster spec file
        output = self.terraform_output(self.csp)
        self.update_spec(output)
        return output

    def destroy(self):
        self.terraform_destroy(self.csp)

    def create_tfvar_nodes(self) -> dict[str, dict]:
        tfvar_nodes = {
            "utilities": {}
            if not self.infra_spec.infrastructure_utilities
            else {
                "1": {
                    "image": self.options.utility_image or self.IMAGE_MAP[self.csp]["utilities"],
                    "instance_type": self.UTILITY_NODE_TYPES[self.csp].get(
                        self.infra_spec.utility_profile
                    ),
                }
            },
            "clusters": {},
            "clients": {},
            "syncgateways": {},
            "kafka_brokers": {},
        }

        for role, nodes in self.node_list.items():
            # If this is a capella test, skip cluster nodes
            if self.infra_spec.capella_infrastructure and (role in ["clusters", "syncgateways"]):
                continue

            i = 0
            for node in nodes:
                node_cluster, node_group = node.split(':')[0].split('.', 2)[1:]
                parameters = self.infra_spec.infrastructure_config()[node_group.split('.')[0]]

                parameters['node_group'] = node_group

                # Try getting image name from cli option
                image = getattr(
                    self.options,
                    "{}_image".format(
                        {
                            "clusters": "cluster",
                            "clients": "client",
                            "syncgateways": "sgw",
                            "kafka_brokers": "kafka",
                        }[role]
                    ),
                )

                # If image name isn't provided as cli param, use hardcoded defaults
                if image is None:
                    image = self.IMAGE_MAP[self.csp][role]
                    if role == "clusters":
                        image = image.get(self.os_arch, image['x86_64'])

                parameters['image'] = image

                # Set disk size and type
                parameters['volume_size'] = int(parameters.get('volume_size', 0))

                storage_class = parameters.get('storage_class', parameters.get('volume_type', None))
                if not storage_class:
                    node_cluster_config = self.infra_spec.infrastructure_section(node_cluster)
                    storage_class = node_cluster_config.get('storage_class')
                parameters['storage_class'] = storage_class

                # Set CSP-specific options
                if self.csp == "azure":
                    parameters["disk_tier"] = parameters.get("disk_tier", "")
                else:
                    # AWS and GCP
                    parameters["iops"] = int(parameters.get("iops", 0))
                    parameters["volume_throughput"] = int(parameters.get("volume_throughput", 0))
                    if self.csp == "gcp":
                        parameters["local_nvmes"] = int(parameters.get("local_nvmes", 0))

                parameters.pop("instance_capacity", None)

                tfvar_nodes[role][str(i := i+1)] = parameters

        return tfvar_nodes

    def _get_managed_id(self) -> str:
        """Return Azure managed identity id based on the active subscription."""
        if self.csp != "azure":
            return ""

        stdout, _, returncode = run_local_shell_command(
            "az identity show --name perfrunner-mi --resource-group perf-resources-eastus",
            err_msg="Failed to get managed identity 'perfrunner-mi' in the current subscription",
        )
        if returncode != 0:
            return ""
        return json.loads(stdout).get("id", "").replace("/resourcegroups/", "/resourceGroups/")

    def _can_terraform(self) -> tuple[dict, bool]:
        """Return the tfvar nodes and a boolean indicating if terraform can be run."""
        tfvar_nodes = self.create_tfvar_nodes()

        if not any(tfvar_nodes.values()) and not self.cloud_storage:
            logger.warning("Nothing to deploy with Terraform.")
            return {}, False

        return tfvar_nodes, True

    def _get_allowed_ips(self) -> list[str]:
        """Return a list of IPs that are allowed to access the deployed resources."""
        allowed_ips = [
            f"{cidr}/32" if "/" not in cidr else cidr
            for cidr in os.environ.get("PERF_ALLOWED_IPS", "").split(",")
            if cidr
        ]
        myip = my_public_ip()
        if not any(IPv4Network(cidr).overlaps(IPv4Network(myip)) for cidr in allowed_ips):
            # Azure NSGs require non-overlapping CIDRs/addresses in security rules, so at minimum
            # we will check if our public ip is already covered in allowed_ips
            allowed_ips.append(f"{myip}/32")
        return allowed_ips

    def populate_tfvars(self) -> bool:
        tfvar_nodes, can_terraform = self._can_terraform()
        if not can_terraform:
            return False

        logger.info("Setting tfvars")
        global_tag = self.options.tag if self.options.tag else ''
        if self.csp == "gcp":
            # GCP doesn't allow uppercase letters in tags
            global_tag = global_tag.lower()

        tfvars = {
            "cloud_region": self.region,
            "cloud_physical_zone": self.physical_zone or "",
            "cluster_nodes": tfvar_nodes["clusters"],
            "client_nodes": tfvar_nodes["clients"],
            "utility_nodes": tfvar_nodes["utilities"],
            "syncgateway_nodes": tfvar_nodes["syncgateways"],
            "kafka_nodes": tfvar_nodes["kafka_brokers"],
            "cloud_storage": self.cloud_storage,
            "deploy_columnar_storage_backend": self.selfmanaged_columnar,
            "global_tag": global_tag,
            "uuid": self.uuid,
            "managed_id": self._get_managed_id(),
            "allowed_ips": self._get_allowed_ips(),
        }

        if self.csp != "gcp":
            tfvars["cloud_logical_zone"] = self.logical_zone or ""

        if self.csp == "azure":
            tfvars["managed_id"] = self._get_managed_id()

        with ConfigFile(f"terraform/{self.csp}/terraform.tfvars.json") as tfvars_file:
            tfvars_file.config = tfvars

        return True

    # Initializes terraform environment.
    def terraform_init(self, csp: str):
        logger.info('Initializating Terraform (terraform init)')
        local(f"cd terraform/{csp} && terraform init >> terraform.log")

    def terraform_plan(self, csp: str) -> str:
        logger.info("Building Terraform deployment plan (terraform plan)")
        plan = "tfplan.out"
        local(f"cd terraform/{csp} && terraform plan -out {plan} >> terraform.log")
        return plan

    # Apply and output terraform deployment.
    def terraform_apply(self, csp: str, plan: str):
        logger.info("Executing Terraform deployment plan (terraform apply)")
        local(f"cd terraform/{csp} && terraform apply -auto-approve {plan}")

    def terraform_output(self, csp: str):
        output = json.loads(local(f"cd terraform/{csp} && terraform output -json", capture=True))
        return output

    def terraform_destroy(self, csp: str):
        logger.info('Building and executing Terraform destruction plan '
                    '(terraform plan -destroy, terraform apply)')
        _, _, returncode = run_local_shell_command(
            f"cd terraform/{csp} && terraform validate", quiet=True
        )
        if returncode != 0:
            logger.info('No resources to destroy with Terraform.')
            return

        local(
            f"cd terraform/{csp} && "
            "terraform plan -destroy -out tfplan_destroy.out >> terraform.log && "
            "terraform apply -auto-approve tfplan_destroy.out"
        )

    # Update spec file with deployed infrastructure.
    def update_spec(self, output):
        # Handle utility nodes first as these don't have customizable node groups
        if self.infra_spec.config.has_section("utilities") and (
            ips := list(output["utility_instance_ips"]["value"].values())
        ):
            public_ips = [ip["public_ip"] for ip in ips]
            self.infra_spec.config.set("utilities", "hosts", "\n".join(public_ips))
            if private_ips := [ip["private_ip"] for ip in ips if "private_ip" in ip]:
                if not self.infra_spec.config.has_section(section := "utility_private_ips"):
                    self.infra_spec.config.add_section(section)
                self.infra_spec.config.set(section, "hosts", "\n".join(private_ips))

        sections = ["clusters", "clients", "syncgateways", "kafka_clusters"]
        cluster_dicts = [
            self.infra_spec.infrastructure_clusters,
            self.infra_spec.infrastructure_clients,
            self.infra_spec.infrastructure_syncgateways,
            self.infra_spec.infrastructure_kafka_clusters,
        ]
        output_keys = [
            "cluster_instance_ips",
            "client_instance_ips",
            "syncgateway_instance_ips",
            "kafka_instance_ips",
        ]
        private_sections = [
            "cluster_private_ips",
            "client_private_ips",
            "syncgateway_private_ips",
            "kafka_private_ips",
        ]

        for section, cluster_dict, output_key, private_section in zip(
            sections, cluster_dicts, output_keys, private_sections
        ):
            if (not self.infra_spec.config.has_section(section)) or (
                self.infra_spec.capella_infrastructure and (section in ["clusters", "syncgateways"])
            ):
                continue

            for cluster, nodes in cluster_dict.items():
                node_list = nodes.strip().split()
                node_info = {
                    "public_ips": [None for _ in node_list],
                    "private_ips": [None for _ in node_list],
                    "subnet_ids": [None for _ in node_list],
                }

                for _, info in output[output_key]["value"].items():
                    node_group = info["node_group"]
                    for i, node in enumerate(node_list):
                        hostname, *extras = node.split(":", maxsplit=1)
                        if hostname.split(".", 2)[-1] == node_group:
                            public_ip = info["public_ip"]
                            if extras:
                                public_ip += ":{}".format(*extras)
                            node_info["public_ips"][i] = public_ip

                            if "private_ip" in info:
                                node_info["private_ips"][i] = info["private_ip"]

                            if "subnet_id" in info:
                                node_info["subnet_ids"][i] = info["subnet_id"]
                            break

                self.infra_spec.config.set(
                    section, cluster, "\n" + "\n".join(node_info["public_ips"])
                )

                if any(private_ips := node_info["private_ips"]):
                    if not self.infra_spec.config.has_section(private_section):
                        self.infra_spec.config.add_section(private_section)
                    self.infra_spec.config.set(
                        private_section, cluster, "\n" + "\n".join(private_ips)
                    )

                if section == "kafka_clusters" and any(subnet_ids := node_info["subnet_ids"]):
                    if not self.infra_spec.config.has_section(section := "kafka_subnet_ids"):
                        self.infra_spec.config.add_section(section)
                    self.infra_spec.config.set(section, cluster, "\n" + "\n".join(subnet_ids))

        if self.cloud_storage or self.selfmanaged_columnar:
            cloud_storage_info = output["cloud_storage"]["value"]
            if (section := "storage") not in self.infra_spec.config.sections():
                self.infra_spec.config.add_section(section)

            if bucket_url := cloud_storage_info.get("storage_bucket"):
                self.infra_spec.config.set(section, "backup", bucket_url)

            if columnar_storage_backend := cloud_storage_info.get("columnar_storage_backend"):
                self.infra_spec.config.set(
                    section, "columnar_storage_backend", columnar_storage_backend
                )

            if self.csp == "azure":
                storage_acc = cloud_storage_info['storage_account']
                self.infra_spec.config.set(section, "azure_storage_account", storage_acc)

        self.infra_spec.update_spec_file()

        with ClusterAnsibleInventoryFile(*self.infra_spec.ssh_credentials) as cloud_ini:
            cloud_ini.set_servers(self.infra_spec.servers)
            cloud_ini.set_syncgateways(self.infra_spec.sgw_servers)
            cloud_ini.set_clients(self.infra_spec.clients)
            cloud_ini.set_kafka_brokers(self.infra_spec.kafka_brokers)


class ControlPlaneManager:
    """Prepares the control plane and updates cluster spec file for Capella perf tests."""

    PROJECT_DELETE_TIMEOUT_MINS = 10

    def __init__(
        self,
        infra_spec: ClusterSpec,
        public_api_url: Optional[str] = None,
        org_id: Optional[str] = None,
        project_id: Optional[str] = None,
        deployment_tag: Optional[str] = None,
    ):
        logger.debug("Control plane manager initialising...")
        self.infra_spec = infra_spec
        self.org_id = org_id
        self.project_id = project_id
        self.tag = deployment_tag

        self.uuid = self.infra_spec.infrastructure_settings.get("uuid", uuid4().hex[:6])
        self.infra_spec.config.set("infrastructure", "uuid", self.uuid)

        if "controlplane" not in self.infra_spec.config:
            self.infra_spec.config.add_section("controlplane")

        if not public_api_url:
            logger.info(
                "No Capella public API URL provided. "
                "Looking for Capella environment info in cluster spec."
            )
            if not (public_api_url := self.infra_spec.controlplane_settings.get("public_api_url")):
                logger.interrupt(
                    "No Capella environment info specified in cluster spec. "
                    "Cannot determine Capella public API URL to proceed."
                )
        else:
            logger.info(
                "Capella public API URL provided for initialization. "
                "Saving Capella environment info to cluster spec."
            )
            env = (
                public_api_url.removeprefix("https://")
                .removesuffix(".nonprod-project-avengers.com")
                .split(".", 1)[1]
            )
            self.infra_spec.config.set("controlplane", "env", env)

        self.infra_spec.update_spec_file()

        logger.info(f"Using Capella public API URL: {public_api_url}")
        self.api_client = CapellaAPIDedicated(
            public_api_url,
            None,
            None,
            os.getenv("CBC_USER"),
            os.getenv("CBC_PWD"),
            os.getenv("CBC_TOKEN_FOR_INTERNAL_SUPPORT"),
        )
        logger.debug("Control plane manager initialised.")

    def save_project_id(self, create_project_if_none: bool = True):
        """After this method is called, a project ID will be saved in the cluster spec file.

        A project ID will be searched for in the following places:
         1. Args provided when creating this class instance
         2. In the cluster spec file

        If no project ID is found, a new project will be created if `create_project_if_none` is
        True.
        """
        if self.project_id is None:
            logger.info(
                "No project ID set during initialization. Looking for project ID in cluster spec."
            )
            if (project_id := self.infra_spec.controlplane_settings.get("project")) is None:
                logger.info("No project ID found in cluster spec.")
                if create_project_if_none:
                    project_name = self.tag or f"perf-{self.uuid}"
                    project_id = self._create_project(self.org_id, project_name)
                    logger.info(f"Created project with ID: {project_id}")
                    self.infra_spec.config.set("controlplane", "project_created", "1")
            else:
                logger.info(f"Found project ID in cluster spec: {project_id}")
            self.project_id = project_id
        else:
            logger.info(f"Project ID already set during initialization: {self.project_id}")

        if self.project_id is None:
            # Nothing to save: no project exists yet, and ConfigParser rejects None.
            # Reached by the cleanup that runs when a deploy failed before creating one.
            logger.info("No project ID to save in cluster spec file.")
            return

        logger.info("Saving project ID in cluster spec file.")
        self.infra_spec.config.set("controlplane", "project", self.project_id)
        self.infra_spec.update_spec_file()

    def save_org_id(self):
        """After this method is called, an org ID will be saved in the cluster spec file.

        An org ID will be searched for in the following places:
         1. Args provided when creating this class instance
         2. In the cluster spec file

         If this doesn't yield an org ID, then the control plane will be queried to find an org
         that is accessible to the user.
        """
        if self.org_id is None:
            logger.info(
                "No organization ID set during initialization. "
                "Looking for organization ID in cluster spec."
            )
            if (org := self.infra_spec.controlplane_settings.get("org")) is None:
                logger.info("No organization ID found in cluster spec.")
                org = self._find_org()
                logger.info(f"Found organization ID: {org}")
            else:
                logger.info(f"Found organization ID in cluster spec: {org}")
            self.org_id = org
        else:
            logger.info(f"Organization ID already set during initialization: {self.org_id}.")

        logger.info("Saving organization ID in cluster spec file.")
        self.infra_spec.config.set("controlplane", "org", self.org_id)
        self.infra_spec.update_spec_file()

    @staticmethod
    def get_api_keys() -> Optional[tuple[str, str]]:
        """Get API keys from env vars or the creds file."""
        access_key = os.getenv("CBC_ACCESS_KEY")
        secret_key = os.getenv("CBC_SECRET_KEY")

        if bool(access_key and secret_key):
            logger.info("Found API keys in env vars.")
            return access_key, secret_key

        if not os.path.isfile(CAPELLA_CREDS_FILE):
            logger.info("No creds file found and no API keys set as env vars.")
            return None

        with open(CAPELLA_CREDS_FILE, "r") as f:
            creds = json.load(f)
            access_key = creds.get("access")
            secret_key = creds.get("secret")
            if access_key and secret_key:
                logger.info("Found API keys in creds file.")
                return access_key, secret_key
            logger.info("No API keys found in creds file.")

        return None

    def save_api_keys(self):
        """After this method is called, a set of control plane API keys will be available.

        API keys will be searched for in the following places:
         1. Environment variables
         2. In the creds file

        If no API keys are found, new API keys will be generated and saved in the creds file.
        """
        logger.info("Getting control plane API keys...")
        if self.get_api_keys() is None:
            key_name = self.tag or f"perf-{self.uuid}"
            key_id, access_key, secret_key = self._generate_api_key(self.org_id, key_name)
            creds = {"id": key_id, "access": access_key, "secret": secret_key}
            with open(CAPELLA_CREDS_FILE, "w") as f:
                json.dump(creds, f)
            logger.info("Saved API keys in creds file.")

    def _find_org(self) -> str:
        logger.info("Finding an accessible organization...")
        resp = self.api_client.list_accessible_tenants()
        raise_for_status(resp)
        org = resp.json()[0]["id"]
        return org

    def _generate_api_key(self, org_id: str, name: str) -> tuple[str, str, str]:
        """Create a control plane API key (an access/secret pair) in the given organization.

        Tries the legacy `/tokens` endpoint first, falling back to the v2 control plane
        endpoint when it isn't served: newer control plane builds have dropped `/tokens`
        and answer it with a 404. Once `/tokens` is retired everywhere, the fallback can
        become the only path.

        Note this deliberately does not use the public v4 API keys endpoint. v4 issues
        bearer tokens, whereas every non-v4 Capella call perfrunner makes is HMAC-signed
        with an access/secret pair (see APIAuth), so an access/secret key is required.
        """
        logger.info(f"Generating control plane API keys in organization {org_id}...")

        resp = self.api_client.create_access_secret_key(name, org_id)
        if resp.status_code == 404:
            logger.info(
                "Legacy API key endpoint is not served. "
                "Falling back to the v2 control plane endpoint."
            )
            resp = self._create_control_plane_api_key(org_id, name)
        raise_for_status(resp)

        payload = resp.json()
        access_key, secret_key = payload.get("access"), payload.get("secret")
        if not (access_key and secret_key):
            # The v2 endpoint names them differently: the key ID doubles as the access
            # key, and the secret comes back as "secretKey". Its "token" field is just
            # base64("<id>:<secretKey>"), so there is nothing extra to read from it.
            access_key, secret_key = payload.get("id"), payload.get("secretKey")
        if not (access_key and secret_key):
            # Deliberately reports field names only: the payload holds a live secret.
            raise ValueError(
                f"No access/secret key pair in API key response (fields: {sorted(payload)})"
            )

        return payload["id"], access_key, secret_key

    def _create_control_plane_api_key(self, org_id: str, name: str) -> requests.Response:
        """Create an organization-scoped API key via the v2 control plane endpoint."""
        url = f"{self.api_client.internal_url}/v2/organizations/{org_id}/apikeys"
        body = {
            "name": name,
            "organizationRoles": ["organizationOwner"],
            "keyType": "machine",
            "description": "Generated by perfrunner",
        }
        return self.api_client.do_internal_request(url, method="POST", params=json.dumps(body))

    def _create_project(self, org_id: str, name: str) -> str:
        logger.info(f"Creating project in organization {org_id}...")
        resp = self.api_client.create_project(org_id, name)
        raise_for_status(resp)
        project = resp.json()["id"]
        return project

    def clean_up_project(self):
        """Destroy project if one was created."""
        if not int(self.infra_spec.controlplane_settings.get("project_created", 0)):
            logger.info("No project was created during this run. Skipping project deletion.")
            return

        interval_secs = 30
        t0 = time()
        while time() < t0 + self.PROJECT_DELETE_TIMEOUT_MINS * 60:
            logger.info(
                f"Trying to deleting project {self.project_id} from organization {self.org_id}..."
            )
            resp = self.api_client.delete_project(self.org_id, self.project_id)
            if (
                resp.status_code == 400
                and (rjson := resp.json())["errorType"] == "DeleteProjectsWithDatabases"
            ):
                logger.warning(rjson["message"])
                sleep(interval_secs)
                continue

            raise_for_status(resp)
            logger.info("Project successfully queued for deletion.")
            return

        logger.error(
            f"Timed out after {self.PROJECT_DELETE_TIMEOUT_MINS} mins "
            "waiting for project to delete."
        )

    def clean_up_api_keys(self):
        """Revoke API keys stored in creds file."""
        if os.path.isfile(CAPELLA_CREDS_FILE):
            logger.info("Revoking API key...")
            with open(CAPELLA_CREDS_FILE, "r") as f:
                creds = json.load(f)
                self.api_client.revoke_access_secret_key(self.org_id, creds["id"])
            os.remove(CAPELLA_CREDS_FILE)

    @staticmethod
    def save_model_api_key(model_api_key_id: str, model_api_key: str):
        """Save the models API key in the temporary credentials file."""
        existing_creds = {}
        try:
            with open(CAPELLA_CREDS_FILE, "r") as f:
                existing_creds = json.load(f)
        except Exception:
            pass

        model_keys = existing_creds.get("model_api_keys", {})
        model_keys.update({"model_api_key_id": model_api_key_id, "model_api_key": model_api_key})
        existing_creds.update({"model_api_keys": model_keys})
        with open(CAPELLA_CREDS_FILE, "w") as f:
            json.dump(existing_creds, f)

    @staticmethod
    def get_model_api_key() -> str:
        """Get the models API key from the temporary credentials file."""
        if not os.path.isfile(CAPELLA_CREDS_FILE):
            return ""

        with open(CAPELLA_CREDS_FILE, "r") as f:
            existing_creds = json.load(f)
        return existing_creds.get("model_api_keys", {}).get("model_api_key", "")

    @staticmethod
    def get_model_api_key_id() -> str:
        """Get the models API key ID from the temporary credentials file."""
        if not os.path.isfile(CAPELLA_CREDS_FILE):
            return ""

        with open(CAPELLA_CREDS_FILE, "r") as f:
            existing_creds = json.load(f)
        return existing_creds.get("model_api_keys", {}).get("model_api_key_id", "")

    @staticmethod
    def save_ams_api_key(role: str, key_id: str, secret: str):
        """Save an Agent Memory Server API key in the temporary credentials file."""
        existing_creds = {}
        try:
            with open(CAPELLA_CREDS_FILE, "r") as f:
                existing_creds = json.load(f)
        except Exception:
            pass

        ams_keys = existing_creds.get("ams_api_keys", {})
        ams_keys[role] = {"id": key_id, "secret": secret}
        existing_creds["ams_api_keys"] = ams_keys
        with open(CAPELLA_CREDS_FILE, "w") as f:
            json.dump(existing_creds, f)

    @staticmethod
    def get_ams_api_key(role: str) -> dict:
        """Get an Agent Memory Server API key entry ({id, secret}) by role."""
        if not os.path.isfile(CAPELLA_CREDS_FILE):
            return {}

        with open(CAPELLA_CREDS_FILE, "r") as f:
            existing_creds = json.load(f)
        return existing_creds.get("ams_api_keys", {}).get(role, {})


class CapellaProvisionedDeployer(CloudVMDeployer):
    def __init__(self, infra_spec: ClusterSpec, options: Namespace):
        super().__init__(infra_spec, options)

        self.test_config = None
        if options.test_config:
            test_config = TestConfig()
            test_config.parse(options.test_config, override=options.override)
            self.test_config = test_config

        if self.test_config and self.test_config.rebalance_settings.nodes_after:
            self.node_list['clusters'] = [
                node
                for nodes, initial_num in zip(self.infra_spec.infrastructure_clusters.values(),
                                              self.test_config.cluster.initial_nodes)
                for node in nodes.strip().split()[:initial_num]
            ]

        self.provisioned_api = CapellaAPIDedicated(
            self.infra_spec.controlplane_settings["public_api_url"],
            None,
            None,
            os.getenv("CBC_USER"),
            os.getenv("CBC_PWD"),
            os.getenv("CBC_TOKEN_FOR_INTERNAL_SUPPORT"),
        )

        if api_keys := ControlPlaneManager.get_api_keys():
            self.provisioned_api.ACCESS, self.provisioned_api.SECRET = api_keys

        # Absent when a deploy failed before creating them. Tolerated so that the cleanup
        # that runs after a failed deploy can no-op instead of raising a KeyError.
        self.tenant_id = self.infra_spec.controlplane_settings.get("org")
        self.project_id = self.infra_spec.controlplane_settings.get("project")

        # right now this depends on capella columnar clusters being "inactive" in the infra spec
        self.cluster_ids = self.infra_spec.capella_cluster_ids

        self.capella_timeout = max(0, self.options.capella_timeout)

    def deploy(self):
        non_capella_output = None
        if not self.options.capella_only:
            # Deploy non-capella resource
            non_capella_output = super().deploy()

        # Deploy capella cluster
        with record_time("capella_provisioned_cluster"):
            if not self.cluster_ids:
                self.deploy_cluster()
            else:
                logger.info(f"Using existing clusters from spec file: {self.cluster_ids}")
            self.wait_for_cluster_deploy()

        if self.options.disable_autoscaling:
            self.disable_autoscaling()

        self.set_backup_node_families()

        # Update cluster spec file
        self.update_capella_spec()

        if not non_capella_output and self.options.vpc_peering:
            # Do VPC peering
            network_info = non_capella_output['network']['value']
            self.peer_vpc(network_info, self.cluster_ids[0])

    def destroy(self):
        # Tear down VPC peering connection
        self.destroy_peering_connection()

        # Destroy non-capella resources
        self.terraform_destroy(self.csp)

        if self.options.keep_cluster:
            logger.info("Skipping cluster destruction: cluster explicitly asked to be kept.")
        else:
            # A provisional cluster can have a workflow attached that needs to be destroyed first
            self.destroy_workflow()
            self.destroy_cluster()
            self.wait_for_cluster_destroy()

    def wait_for_cluster_destroy(self):
        logger.info('Waiting for clusters to be destroyed...')

        pending_clusters = [cluster_id for cluster_id in self.cluster_ids]
        timeout_mins = self.capella_timeout
        interval_secs = 30
        t0 = time()
        while pending_clusters and (time() - t0) < timeout_mins * 60:
            sleep(interval_secs)

            resp = self.provisioned_api.get_project_clusters(self.tenant_id, self.project_id)
            raise_for_status(resp)

            pending_clusters = []
            for cluster in resp.json().get("data", []):
                if (cluster_id := cluster.get("data", {}).get("id")) in self.cluster_ids:
                    pending_clusters.append(cluster_id)
                    logger.info(f"Cluster {cluster_id} not destroyed yet")

        if pending_clusters:
            logger.error(f"Timed out after {timeout_mins} mins waiting for clusters to delete.")
            for cluster_id in pending_clusters:
                logger.error(
                    f"DataDog link for debugging (cluster {cluster_id}): "
                    f"{format_datadog_link(cluster_id=cluster_id)}"
                )
        else:
            logger.info("All clusters destroyed.")

    @staticmethod
    def capella_server_group_sizes(node_schemas):
        server_groups = {}
        for node in node_schemas:
            name, services = node.split(':')[:2]

            _, cluster, node_group, _ = name.split('.')
            services_set = tuple(set(services.split(',')))

            node_tuple = (node_group, services_set)

            if cluster not in server_groups:
                server_groups[cluster] = [node_tuple]
            else:
                server_groups[cluster].append(node_tuple)

        server_group_sizes = {
            cluster: Counter(node_tuples) for cluster, node_tuples in server_groups.items()
        }

        return server_group_sizes

    @staticmethod
    def construct_capella_server_groups(infra_spec,
                                        node_schemas,
                                        enable_disk_autoscaling: bool = True):
        """Create correct server group objects for deploying clusters using internal API.

        Sample server group template:
        ```
        {
            "count": 3,
            "services": [
                {"type": "kv"},
                {"type": "index"}
            ],
            "compute": {
                "type": "r5.2xlarge",
                "cpu": 0,
                "memoryInGb": 0
            },
            "disk": {
                "type": "io2",
                "sizeInGb": 50,
                "iops": 3000
            }
        }
        ```
        """
        server_groups = CapellaProvisionedDeployer.capella_server_group_sizes(node_schemas)

        cluster_list = []
        for cluster, server_groups in server_groups.items():
            server_list = []
            cluster_params = infra_spec.infrastructure_section(cluster)

            for (node_group, services), size in server_groups.items():
                node_group_config = infra_spec.infrastructure_section(node_group)

                storage_class = node_group_config.get(
                    'volume_type', node_group_config.get(
                        'storage_class', cluster_params.get('storage_class')
                    )
                ).lower()

                if infra_spec.capella_backend == 'azure' and 'disk_tier' in node_group_config:
                    disk_tier = node_group_config['disk_tier']
                else:
                    disk_tier = ""

                server_group = {
                    'count': size,
                    'services': [{'type': svc} for svc in services],
                    'compute': {
                        'type': node_group_config['instance_type'],
                        'cpu': 0,
                        'memoryInGb': 0
                    },
                    'disk': {
                        'type': storage_class
                        if infra_spec.capella_backend != 'azure'
                        else disk_tier,
                        'sizeInGb': int(node_group_config['volume_size']),
                    },
                    'diskAutoScaling': {
                        "enabled": enable_disk_autoscaling
                    }
                }

                if infra_spec.capella_backend == 'aws':
                    server_group['disk']['iops'] = int(node_group_config.get('iops', 3000))
                elif infra_spec.capella_backend == 'gcp' and storage_class == 'hyperdisk-balanced':
                    server_group['disk']['iops'] = int(node_group_config['iops'])

                server_list.append(server_group)

            cluster_list.append(server_list)

        return cluster_list

    def deploy_cluster(self):
        specs = self.construct_capella_server_groups(
            self.infra_spec,
            self.node_list['clusters'],
            self.options.enable_disk_autoscaling)
        names = [self.capella_name(c) for c in self.infra_spec.infrastructure_clusters]

        for name, spec in zip(names, specs):
            config = {
                "cidr": self.get_available_cidr(),
                "name": name,
                "description": "",
                "projectId": self.project_id,
                "provider": {"aws": "hostedAWS", "gcp": "hostedGCP", "azure": "hostedAzure"}[
                    self.csp
                ],
                "region": self.region,
                "singleAZ": not self.options.multi_az,
                "server": self.options.capella_cb_version,
                "configurationType": "multiNode" if int(spec[0]["count"]) != 1 else "singleNode",
                "specs": spec,
                "package": "enterprise",
            }

            if self.csp == "aws" and not self.options.multi_az:
                config["zones"] = [self.physical_zone]

            logger.info(f"Deploying Operational cluster with config: {pretty_dict(config)}")

            override_conf = {}
            if (server := self.options.capella_cb_version) and (ami := self.options.capella_ami):
                override_conf |= {"server": server, "image": ami}
            if agent_hash := self.options.capella_operational_agent_hash:
                override_conf["agent"] = {"hash": agent_hash}
            if release_id := self.options.release_id:
                override_conf["releaseId"] = release_id
            if backup_ami := self.options.capella_backup_ami:
                override_conf["backupImage"] = backup_ami
            if backup_agent := self.options.capella_backup_agent_hash:
                override_conf["backupAgent"] = {"hash": backup_agent}

            if override_conf:
                logger.info(f"Adding overrides to deployment config: {pretty_dict(override_conf)}")
                config["overRide"] = override_conf | {"token": os.getenv("CBC_OVERRIDE_TOKEN")}
                config.pop("server")

            resp = self.provisioned_api.create_cluster_customAMI(self.tenant_id, config)
            raise_for_status(resp)
            cluster_id = resp.json().get('id')
            self.cluster_ids.append(cluster_id)

            logger.info(
                f"Initialised cluster deployment for cluster {cluster_id} \n  config: {config}"
            )
            logger.info('Saving cluster ID to spec file.')
            self.infra_spec.config.set("controlplane", "cluster_ids", "\n".join(self.cluster_ids))
            self.infra_spec.update_spec_file()

    def wait_for_cluster_deploy(self):
        timeout_mins = self.capella_timeout
        interval_secs = 30
        pending_clusters = [cluster_id for cluster_id in self.cluster_ids]
        t0 = time()
        while pending_clusters and (time() - t0) < timeout_mins * 60:
            sleep(interval_secs)

            statuses = []
            for cluster_id in pending_clusters:
                status_obj = (
                    self.provisioned_api.get_cluster_internal(
                        self.tenant_id, self.project_id, cluster_id
                    )
                    .json()
                    .get("data", {})
                    .get("status", {})
                )
                status = status_obj.get("state")
                logger.info(f"Cluster state for {cluster_id}: {status}")
                if status == "deployment_failed":
                    logger.error(
                        f"Deployment failed for cluster {cluster_id}. "
                        f"Full status: {pretty_dict(status_obj)} "
                        f"DataDog link for debugging: {format_datadog_link(cluster_id=cluster_id)}"
                    )
                    exit(1)
                statuses.append(status)

            pending_clusters = [
                pending_clusters[i] for i, status in enumerate(statuses) if status != "healthy"
            ]

        if pending_clusters:
            logger.error(f"Clusters not all healthy after {timeout_mins} mins")
            for cluster_id in pending_clusters:
                logger.error(
                    f"DataDog link for debugging (cluster {cluster_id}): "
                    + format_datadog_link(cluster_id=cluster_id)
                )
            exit(1)

    def destroy_cluster(self):
        for cluster_id in self.cluster_ids:
            logger.info(f"Deleting Capella cluster {cluster_id}...")
            resp = self.provisioned_api.delete_cluster_internal(
                self.tenant_id, self.project_id, cluster_id
            )
            raise_for_status(resp)
            logger.info("Capella cluster successfully queued for deletion.")

    def get_available_cidr(self):
        resp = self.provisioned_api.get_deployment_options(self.tenant_id, self.csp)

        return resp.json().get("cidr", {}).get("suggestedBlock")

    def get_deployed_cidr(self, cluster_id: str) -> Optional[str]:
        resp = self.provisioned_api.get_cluster_internal(
            self.tenant_id, self.project_id, cluster_id
        )
        return resp.json().get("data", {}).get("cidr")

    def get_hostnames(self, cluster_id):
        resp = self.provisioned_api.get_nodes(tenant_id=self.tenant_id,
                                              project_id=self.project_id,
                                              cluster_id=cluster_id)
        nodes = resp.json()['data']
        nodes = [node['data'] for node in nodes]
        services_per_node = {node['hostname']: node['services'] for node in nodes}

        kv_nodes = []
        non_kv_nodes = []
        for hostname, services in services_per_node.items():
            services_string = ','.join(SERVICES_CAPELLA_TO_PERFRUNNER[svc] for svc in services)
            if 'kv' in services_string:
                kv_nodes.append(f"{hostname}:{services_string}")
            else:
                non_kv_nodes.append(f"{hostname}:{services_string}")

        ret_list = kv_nodes + non_kv_nodes
        return ret_list

    def update_capella_spec(self):
        if not self.infra_spec.config.has_section("clusters_schemas"):
            self.infra_spec.config.add_section("clusters_schemas")
        for option, value in self.infra_spec.infrastructure_clusters.items():
            self.infra_spec.config.set('clusters_schemas', option, value)

        for i, cluster_id in enumerate(self.cluster_ids):
            hostnames = self.get_hostnames(cluster_id)
            cluster = self.infra_spec.config.options('clusters')[i]
            self.infra_spec.config.set('clusters', cluster, '\n' + '\n'.join(hostnames))

        self.infra_spec.update_spec_file()

    def disable_autoscaling(self):
        if self.provisioned_api.TOKEN_FOR_INTERNAL_SUPPORT is None:
            logger.error('Cannot create circuit breaker to prevent auto-scaling. No value found '
                         'for CBC_TOKEN_FOR_INTERNAL_SUPPORT, so cannot authenticate with CP API.')
            return

        for cluster_id in self.cluster_ids:
            logger.info(
                "Creating deployment circuit breaker to prevent auto-scaling "
                f"for cluster {cluster_id}."
            )

            resp = self.provisioned_api.create_circuit_breaker(cluster_id)
            raise_for_status(resp)

            resp = self.provisioned_api.get_circuit_breaker(cluster_id)
            raise_for_status(resp)

            logger.info(f"Circuit breaker created: {pretty_dict(resp.json())}")

    def set_backup_node_families(self):
        if not (families := self.infra_spec.infrastructure_settings.get("backup_node_families")):
            return

        if self.csp != "gcp":
            logger.interrupt("backup_node_families is only supported for Capella GCP clusters.")

        if self.provisioned_api.TOKEN_FOR_INTERNAL_SUPPORT is None:
            logger.interrupt(
                "Cannot set backup node families. No value found for "
                "CBC_TOKEN_FOR_INTERNAL_SUPPORT, so cannot authenticate with CP API."
            )

        config = {"gcp": {"families": [family.strip() for family in families.split(",")]}}
        for cluster_id in self.cluster_ids:
            logger.info(
                f"Setting backup node families for cluster {cluster_id}: {pretty_dict(config)}"
            )
            url = (
                f"{self.provisioned_api.internal_url}/internal/support/configs/"
                f"{cluster_id}/bucketBackup"
            )
            resp = self.provisioned_api._urllib_request(
                url,
                "PUT",
                params=json.dumps({"value": config}),
                headers=self.provisioned_api.cbc_api_request_headers,
            )
            raise_for_status(resp)

            resp = self.provisioned_api._urllib_request(
                url, method="GET", headers=self.provisioned_api.cbc_api_request_headers
            )
            raise_for_status(resp)
            logger.info(f"Backup node families stored: {pretty_dict(resp.json())}")

    def peer_vpc(self, network_info, cluster_id):
        logger.info('Setting up VPC peering...')
        if self.csp == "aws":
            peering_connection = self._peer_vpc_aws(network_info, cluster_id)
        elif self.csp == "gcp":
            peering_connection, dns_managed_zone, client_vpc = self._peer_vpc_gcp(network_info,
                                                                                  cluster_id)
            self.infra_spec.config.set('infrastructure', 'dns_managed_zone', dns_managed_zone)
            self.infra_spec.config.set('infrastructure', 'client_vpc', client_vpc)

        if peering_connection:
            self.infra_spec.config.set('infrastructure', 'peering_connection', peering_connection)
            self.infra_spec.update_spec_file()
        else:
            exit(1)

    def _peer_vpc_aws(self, network_info, cluster_id) -> str:
        # Initiate VPC peering
        logger.info('Initiating peering')

        client_vpc = network_info['vpc_id']
        cidr = network_info['subnet_cidr']
        route_table = network_info['route_table_id']
        cluster_cidr = self.get_deployed_cidr(cluster_id)

        logger.info(f"Adding Capella private network (AWS): VPC ID = {client_vpc}")

        account_id = local('AWS_PROFILE=default env/bin/aws sts get-caller-identity '
                           '--query Account --output text',
                           capture=True)

        data = {
            "name": "perftest-network",
            "aws": {
                "accountId": account_id,
                "vpcId": client_vpc,
                "region": self.region,
                "cidr": cidr
            },
            "provider": "aws"
        }

        peering_connection_id = None

        try:
            resp = self.provisioned_api.create_private_network(
                self.tenant_id, self.project_id, cluster_id, data)
            private_network_id = resp.json()['id']

            # Get AWS CLI commands that we need to run to complete the peering process
            logger.info('Accepting peering request')
            resp = self.provisioned_api.get_private_network(
                self.tenant_id, self.project_id, cluster_id, private_network_id)
            aws_commands = resp.json()['data']['commands']
            peering_connection_id = resp.json()['data']['aws']['providerId']

            # Finish peering process using AWS CLI
            for command in aws_commands:
                local(f"AWS_PROFILE=default env/bin/{command}")

            # Finally, set up route table in our client VPC
            logger.info('Configuring route table in client VPC')
            local(
                f"AWS_PROFILE=default env/bin/aws --region {self.region} ec2 create-route "
                f"--route-table-id {route_table} "
                f"--destination-cidr-block {cluster_cidr} "
                f"--vpc-peering-connection-id {peering_connection_id}"
            )
        except Exception as e:
            logger.error(f"Failed to complete VPC peering: {e}")

        return peering_connection_id

    def _peer_vpc_gcp(self, network_info, cluster_id) -> tuple[str, str]:
        # Initiate VPC peering
        logger.info('Initiating peering')

        client_vpc = network_info['vpc_id']
        cidr = network_info['subnet_cidr']
        service_account = local("gcloud config get account", capture=True)

        logger.info(f"Adding Capella private network (GCP): VPC name = {client_vpc}")

        project_id = local('gcloud config get project', capture=True)

        data = {
            "name": "perftest-network",
            "gcp": {
                "projectId": project_id,
                "networkName": client_vpc,
                "cidr": cidr,
                "serviceAccount": service_account
            },
            "provider": "gcp"
        }

        peering_connection_name = None
        dns_managed_zone_name = None

        try:
            resp = self.provisioned_api.create_private_network(
                self.tenant_id, self.project_id, cluster_id, data)
            private_network_id = resp.json()['id']

            # Get gcloud commands that we need to run to complete the peering process
            logger.info('Accepting peering request')
            resp = self.provisioned_api.get_private_network(
                self.tenant_id, self.project_id, cluster_id, private_network_id)
            gcloud_commands = resp.json()['data']['commands']

            # Finish peering process using gcloud
            for command in gcloud_commands:
                local(command)

            peering_connection_name, capella_vpc_uri = local(
                (
                    "gcloud compute networks peerings list "
                    f"--network={client_vpc} "
                    '--format="value(peerings[].name,peerings[].network)"'
                ),
                capture=True,
            ).split()

            dns_managed_zone_name = local(
                (
                    "gcloud dns managed-zones list "
                    f'--filter="(peeringConfig.targetNetwork.networkUrl = {capella_vpc_uri})" '
                    '--format="value(name)"'
                ),
                capture=True,
            )
        except Exception as e:
            logger.error(f"Failed to complete VPC peering: {e}")

        return peering_connection_name, dns_managed_zone_name, client_vpc

    def destroy_peering_connection(self):
        logger.info("Destroying peering connection...")
        if self.csp == "aws":
            self._destroy_peering_connection_aws()
        elif self.csp == "gcp":
            self._destroy_peering_connection_gcp()

    def _destroy_peering_connection_aws(self):
        peering_connection = self.infra_spec.infrastructure_settings.get('peering_connection', None)

        if not peering_connection:
            logger.warning("No peering connection ID found in cluster spec; nothing to destroy.")
            return

        local(
            "AWS_PROFILE=default env/bin/aws "
            f"--region {self.region} ec2 delete-vpc-peering-connection "
            f"--vpc-peering-connection-id {peering_connection}"
        )

    def _destroy_peering_connection_gcp(self):
        peering_connection = self.infra_spec.infrastructure_settings.get('peering_connection', None)

        if not peering_connection:
            logger.warning("No peering connection ID found in cluster spec; nothing to destroy.")
            return

        dns_managed_zone = self.infra_spec.infrastructure_settings['dns_managed_zone']
        client_vpc = self.infra_spec.infrastructure_settings['client_vpc']

        local(
            f"gcloud compute networks peerings delete {peering_connection} --network={client_vpc}"
        )
        local(f"gcloud dns managed-zones delete {dns_managed_zone}")

    def destroy_workflow(self):
        # In the future we could go through all the deployed workflows attached to the
        # cluster and destroy them. But, as of now, the APIs to check this may not exist in some
        # branches. Instead here we will only destroy the workflows if the test has explicitly
        # deployed them. Tests deploying several workflows store their ids comma-separated.
        workflow_ids = self.infra_spec.controlplane_settings.get("workflow_id", "")
        if not workflow_ids:
            return

        cluster_id = self.cluster_ids[0]
        for workflow_id in workflow_ids.split(","):
            try:
                logger.info(f"Destroying workflow {workflow_id}")
                resp = self.provisioned_api.delete_autovec_workflow(
                    self.tenant_id, self.project_id, cluster_id, workflow_id
                )
                raise_for_status(resp)
                self.wait_for_workflow_destroy(cluster_id, workflow_id)
            except Exception as e:
                logger.error(f"Error while waiting for a workflow to be destroyed: {e}")

    def wait_for_workflow_destroy(self, cluster_id: str, workflow_id: str, max_retries: int = 120):
        logger.info(f"Waiting for workflow {workflow_id} to be destroyed")
        for _ in range(max_retries):
            resp = self.provisioned_api.get_autovec_workflow(
                self.tenant_id, self.project_id, cluster_id, workflow_id
            )
            if resp.status_code == 404:
                return
            sleep(5)
        # A workflow can get stuck in destroyFailed and never reach 404. Give up so the rest of the
        # teardown can proceed; the cluster destroy will surface the leak
        logger.error(f"Workflow {workflow_id} was not destroyed after {max_retries} checks.")


class EKSDeployer(CloudVMDeployer):
    pass


class AppServicesDeployer(CapellaProvisionedDeployer):
    def __init__(self, infra_spec: ClusterSpec, options: Namespace):
        super().__init__(infra_spec, options)
        self.appsvc_ids = []

    def deploy(self):
        # One App Services backend per Capella cluster
        for cluster_id in self.cluster_ids:
            logger.info(f'Started deploying the AS for cluster {cluster_id}')
            # Create sgw backend(app services)
            with record_time("app_services_cluster"):
                sgw_cluster_id = self.deploy_cluster_internal_api(cluster_id)

            with record_time("app_services_db"):
                self.deploy_app_endpoints(cluster_id, sgw_cluster_id)

            # Add allowed IPs
            logger.info("Whitelisting IPs")
            for client_ip in self.infra_spec.client_ips:
                self.allow_ip_sgw(cluster_id, sgw_cluster_id, client_ip)

            # Allow my IP
            logger.info("Whitelisting own IP on sgw backend")
            self.allow_ip_sgw(cluster_id, sgw_cluster_id, my_public_ip())

    def allow_ip_sgw(self, cluster_id: str, sgw_cluster_id: str, ip: str, attempts: int = 3):
        """Allowlist ``ip`` on the App Services backend, retrying transient Capella API failures.

        A missing entry only shows up later: App Services answers that IP with a 403 for the whole
        run. A retry can find the entry added by an earlier attempt that timed out, which is fine.
        """
        for attempt in range(1, attempts + 1):
            try:
                # add_allowed_ip_sgw builds its URL with cluster_id and backend_id swapped
                resp = self.provisioned_api.add_allowed_ip_sgw(
                    self.tenant_id, self.project_id, sgw_cluster_id, cluster_id, ip
                )
            except Exception as e:
                # The Capella client fails with an AttributeError when a request times out
                logger.warning(f"Allowlisting {ip} failed (attempt {attempt}/{attempts}): {e}")
            else:
                if resp is None:
                    # The Capella client returns None on timeouts and connection errors
                    logger.warning(
                        f"Allowlisting {ip} failed (attempt {attempt}/{attempts}): no response"
                    )
                elif resp.ok:
                    return
                elif resp.status_code == 422 and "duplicate" in resp.text.lower():
                    logger.info(f"{ip} is already allowlisted on {sgw_cluster_id}")
                    return
                else:
                    logger.warning(
                        f"Allowlisting {ip} failed (attempt {attempt}/{attempts}): "
                        f"{resp.status_code} {resp.text}"
                    )
            if attempt < attempts:
                sleep(30)
        raise Exception(f"Could not allowlist {ip} on App Services backend {sgw_cluster_id}")

    def deploy_app_endpoints(self, cluster_id: str, sgw_cluster_id: str):
        user = {
            "email": "",
            "password": "Password123!",
            "name": "guest",
            "disabled": False,
            "admin_channels": ["*"],
            "admin_roles": [],
        }

        for bucket_name in self.test_config.buckets:
            # Create sgw database(app endpoint)
            logger.info("Deploying sgw database")
            sgw_db_name = self.deploy_sgw_db(cluster_id, sgw_cluster_id, bucket_name)

            # Set sync function
            logger.info("Setting sync function")
            self.provisioned_api.update_sync_function_sgw(
                self.tenant_id,
                self.project_id,
                cluster_id,
                sgw_cluster_id,
                sgw_db_name + "._default._default",
                "function (doc) { channel(doc.channels); }",
            )

            # Add app roles
            logger.info("Adding app roles")
            self.provisioned_api.add_app_role_sgw(
                self.tenant_id,
                self.project_id,
                cluster_id,
                sgw_cluster_id,
                sgw_db_name,
                {"name": "moderator", "admin_channels": []},
            )

            self.provisioned_api.add_app_role_sgw(
                self.tenant_id,
                self.project_id,
                cluster_id,
                sgw_cluster_id,
                sgw_db_name,
                {"name": "admin", "admin_channels": []},
            )

            # Add user
            logger.info("Adding user")
            self.provisioned_api.add_user_sgw(
                self.tenant_id,
                self.project_id,
                cluster_id,
                sgw_cluster_id,
                sgw_db_name,
                user,
            )

            # Add admin user
            bucket_count = bucket_name.split("-")[1]
            admin_name = f"admin{bucket_count}"
            logger.info(f"Adding admin user: {admin_name}")
            admin_user = {
                "name": admin_name,
                "password": "Password123!",
                "allEndpoints": True,
                "endpoints": [],
            }
            resp = self.provisioned_api.add_admin_user_sgw(
                self.tenant_id, self.project_id, cluster_id, sgw_cluster_id, admin_user
            )
            logger.info(f"The response is: {resp}")
            # Update cluster spec file
            self.update_app_services_spec(cluster_id, sgw_cluster_id, sgw_db_name)

    def destroy(self):
        # Destroy capella cluster
        sgw_cluster_ids = self.infra_spec.capella_sgw_cluster_ids
        logger.info(f'The app services cluster ids are: {sgw_cluster_ids}')
        for cluster_id, sgw_cluster_id in zip(self.cluster_ids, sgw_cluster_ids):
            logger.info(f"Deleting App Services cluster {sgw_cluster_id}...")
            self.destroy_cluster_internal_api(cluster_id, sgw_cluster_id)

    def update_app_services_spec(self, cluster_id, sgw_cluster_id, sgw_db_name):
        # Get sgw public and private ips
        resp = self.provisioned_api.get_sgw_links(
            self.tenant_id, self.project_id, cluster_id, sgw_cluster_id, sgw_db_name
        )

        logger.info(f'The connect response is: {resp}')
        links = resp.json().get('data')
        adminurl = urlparse(links.get('adminURL')).hostname
        logger.info(f'The admin url is: {adminurl}')
        publicurl = urlparse(links.get('publicURL')).hostname
        logger.info(f'The public url is: {publicurl}')
        if "sgw_schemas" not in self.infra_spec.config:
            self.infra_spec.config.add_section('sgw_schemas')
        for option, value in self.infra_spec.infrastructure_syncgateways.items():
            self.infra_spec.config.set('sgw_schemas', option, value)

        # Each cluster's backend replaces the [syncgateways] option in the same position as the
        # cluster, so a 2-cluster spec keeps syncgateways1 and syncgateways2 apart
        cluster_idx = self.cluster_ids.index(cluster_id)
        sgw_option = self.infra_spec.config.options('syncgateways')[cluster_idx]
        sgw_list = []
        for _ in range(self.test_config.syncgateway_settings.nodes):
            sgw_list.append(publicurl)
        logger.info(f'the sgw list is: {sgw_list}')
        self.infra_spec.config.set('syncgateways', sgw_option, '\n' + '\n'.join(sgw_list))
        self.infra_spec.update_spec_file()

    @staticmethod
    def capella_sgw_group_sizes(self, node_schemas):
        sgw_groups = {}
        for node in node_schemas:
            _, cluster, node_group, _ = node.split('.')
            if cluster not in sgw_groups:
                sgw_groups[cluster] = [node_group]
            else:
                sgw_groups[cluster].append(node_group)

        sgw_group_sizes = {
            cluster: Counter(node_groups) for cluster, node_groups in sgw_groups.items()
        }

        return sgw_group_sizes

    def construct_capella_sgw_groups(self, infra_spec, node_schemas):
        sgw_groups = AppServicesDeployer.capella_sgw_group_sizes(node_schemas)

        for sgw_groups in sgw_groups.items():

            for (node_group) in sgw_groups.items():
                node_group_config = infra_spec.infrastructure_section(node_group)

                return node_group_config['instance_type']

    def deploy_cluster_internal_api(self, cluster_id: str):
        """Sample config.

        {
            "clusterId": "71eff4a9-bc4a-442f-8196-3339f9128c08",
            "name": "my-sync-gateway-backend",
            "description": "sgw backend that drives my amazing app",
            "version": 3.3,
            "desired_capacity": 2,
            "compute": {"type":"c5.large"}
        }
        """
        config = {
            "clusterId": cluster_id,
            "name": self.capella_name(
                list(self.infra_spec.infrastructure_clusters)[self.cluster_ids.index(cluster_id)]
            ),
            "description": "",
            "desired_capacity": self.test_config.syncgateway_settings.nodes,
            "compute": {"type": self.test_config.syncgateway_settings.instance},
        }

        if self.options.capella_sgw_version:
            config['version'] = self.options.capella_sgw_version

        logger.info(f'The payload is: {config}')

        resp = self.provisioned_api.create_sgw_backend(self.tenant_id, config)
        raise_for_status(resp)
        sgw_cluster_id = resp.json().get('id')
        self.appsvc_ids.append(sgw_cluster_id)
        logger.info(f'Initialised App Svc deployment {sgw_cluster_id} for cluster {cluster_id}')
        logger.info(f'App services IDs: {self.appsvc_ids}')
        logger.info('Saving app services ID to spec file.')

        self.infra_spec.config.set('controlplane', 'app_services_cluster',
                                   "\n".join(self.appsvc_ids))
        self.infra_spec.update_spec_file()

        timeout_mins = self.capella_timeout
        interval_secs = 30
        pending_sgw_cluster = sgw_cluster_id
        t0 = time()
        while pending_sgw_cluster and (time() - t0) < timeout_mins * 60:
            sleep(interval_secs)

            status = (
                self.provisioned_api.get_sgw_info(
                    self.tenant_id, self.project_id, cluster_id, sgw_cluster_id
                )
                .json()
                .get("data")
                .get("status")
                .get("state")
            )
            logger.info(f'Cluster state for {pending_sgw_cluster}: {status}')
            if status == "deploymentFailed":
                logger.error(
                    f"Deployment failed for Backend {pending_sgw_cluster}. "
                    f"DataDog link: {format_datadog_link(app_service_id=pending_sgw_cluster)}"
                )
                exit(1)

            if status == "healthy":
                pending_sgw_cluster = None

        if pending_sgw_cluster:
            # App Services rejects database creation until the backend is healthy, so there is no
            # point carrying on
            logger.error(
                f"Backend {pending_sgw_cluster} not healthy after {timeout_mins} mins. "
                f"DataDog link: {format_datadog_link(app_service_id=pending_sgw_cluster)}"
            )
            exit(1)

        return sgw_cluster_id

    def deploy_sgw_db(self, cluster_id: str, sgw_cluster_id: str, bucket_name: str) -> str:
        """Sample config.

        {
            "name": "sgw-1",
            "sync": "",
            "bucket": "bucket-1",
            "delta_sync": false,
            "import_filter": ""
        }
        """
        bucket_count = int(bucket_name.split("-")[1])
        sgw_db_name = f'db-{bucket_count}'
        logger.info(f"The sgw db name is: {sgw_db_name}")
        config = {
            "name": sgw_db_name,
            "bucket": bucket_name,
            "delta_sync": False,
        }
        collections_map = self.test_config.collection.collection_map

        if collections_map:
            """Add collection parameters
            "scopes": {
                "scope-1": {
                    "collections": {
                        "collection-1": {
                            "sync": "function(doc1){channel(doc1.channels);}",
                            "import_filter": "function(doc1){return true;}"
                        }
                    }
                }
            }
            """

            bucket = bucket_name
            target_scope_collections = collections_map[bucket]
            target_scopes = set()
            target_collections = set()

            for scope, collections in target_scope_collections.items():
                for collection, options in collections.items():
                    if options['load'] == 1 and options['access'] == 1:
                        target_scopes.add(scope)
                        target_collections.add(collection)

            scope_count = len(target_scopes)
            collection_count = len(target_collections)

            logger.info(f'The number of scopes is: {scope_count}')

            logger.info(f'The number of collections is: {collection_count}')
            config["scopes"] = {}
            scopes = {}
            for scope in target_scopes:
                logger.info(f'The current scope is: {scope}')
                collections = {}
                collections["collections"] = {}
                for collection in target_collections:
                    collections["collections"][collection] = {
                        "import_filter": "",
                        "sync": "function (doc) { channel(doc.channels); }"
                    }
                scopes[scope] = collections
            config["scopes"] = scopes
        logger.info(f'The configuration is: {config}')

        with record_time("app_services_per_db", sgw_db_name):
            self._deploy_app_services_db(
                cluster_id, sgw_cluster_id, sgw_db_name, bucket_count, config
            )

        return sgw_db_name

    def _deploy_app_services_db(
        self,
        cluster_id: str,
        sgw_cluster_id: str,
        sgw_db_name: str,
        bucket_count: int,
        config: dict,
    ):
        resp = self.provisioned_api.create_sgw_database(
            self.tenant_id, self.project_id, cluster_id, sgw_cluster_id, config
        )
        raise_for_status(resp)
        logger.info(f'The response for creating the sgw db is: {resp.json()}')
        sgw_db_id = resp.json().get('id')
        logger.info(f"Initialised sgw database deployment {sgw_db_id}")

        num_sgw = 0
        timeout_mins = self.capella_timeout
        t0 = time()
        # We need to have the same number of sgw databases as the number of buckets
        logger.info(f"Waiting for {sgw_db_name} sgw databases to be online")
        while num_sgw < bucket_count:
            sleep(10)
            resp = self.provisioned_api.get_sgw_databases(
                self.tenant_id, self.project_id, cluster_id, sgw_cluster_id
            ).json()
            new_resp = resp.get('data')
            if new_resp is not None:
                num_sgw = 0
                for resp_bit in new_resp:
                    data_resp = resp_bit.get('data')
                    state = data_resp.get('state')
                    logger.info(f'The state is: {state}')

                    if state == 'Offline':
                        # Resume sgw database
                        logger.info('Resuming sgw database')
                        self.provisioned_api.resume_sgw_database(
                            self.tenant_id,
                            self.project_id,
                            cluster_id,
                            sgw_cluster_id,
                            sgw_db_name,
                        )

                    if state == 'Online':
                        num_sgw += 1
            logger.info(f'The number of sgw databases is: {num_sgw}')
            if num_sgw < bucket_count and (time() - t0) > timeout_mins * 60:
                logger.error(f"SGW database deployment timed out after {timeout_mins} mins")
                exit(1)

        logger.info("SGW databases successfully created")

    def destroy_cluster_internal_api(self, cluster_id: str, sgw_cluster_id: str):
        logger.info('Deleting Capella App Services cluster...')
        logger.info(f'The cluster id is: {cluster_id}')
        logger.info(f'The sgw cluster id is: {sgw_cluster_id}')
        resp = self.provisioned_api.delete_sgw_backend(
            self.tenant_id, self.project_id, cluster_id, sgw_cluster_id
        )

        timeout_mins = self.capella_timeout
        interval_secs = 30
        pending_sgw_cluster = sgw_cluster_id
        t0 = time()
        while pending_sgw_cluster and (time() - t0) < timeout_mins * 60:
            sleep(interval_secs)
            try:
                status = self.provisioned_api.get_sgw_info(
                    self.tenant_id, self.project_id, cluster_id, sgw_cluster_id
                )
                status = status.json().get('data').get('status').get('state')
                logger.info(f'Cluster state for {pending_sgw_cluster}: {status}')
            except Exception as e:
                logger.info(f'The exception is: {e}')
                sleep(30)
                break

        raise_for_status(resp)
        logger.info('Capella App Services cluster successfully queued for deletion.')


class CapellaColumnarDeployer(CloudVMDeployer):
    def __init__(self, infra_spec: ClusterSpec, options: Namespace):
        super().__init__(infra_spec, options)

        test_config = TestConfig()
        if options.test_config:
            test_config.parse(options.test_config, override=options.override)
        else:
            test_config.override(options.override)
        self.test_config = test_config

        access, secret = None, None
        if api_keys := ControlPlaneManager.get_api_keys():
            access, secret = api_keys

        self.columnar_api = CapellaAPIColumnar(
            self.infra_spec.controlplane_settings["public_api_url"],
            secret,
            access,
            os.getenv("CBC_USER"),
            os.getenv("CBC_PWD"),
            os.getenv("CBC_TOKEN_FOR_INTERNAL_SUPPORT"),
        )

        # Absent when a deploy failed before creating them. Tolerated so that the cleanup
        # that runs after a failed deploy can no-op instead of raising a KeyError.
        self.tenant_id = self.infra_spec.controlplane_settings.get("org")
        self.project_id = self.infra_spec.controlplane_settings.get("project")
        self.instance_ids = self.infra_spec.controlplane_settings.get("columnar_ids", "").split()

        # right now this depends on capella operational clusters being "inactive" in the infra spec
        self.cluster_ids = self.infra_spec.capella_cluster_ids

        self.deployment_durations = {}
        self.capella_timeout = max(0, self.options.capella_timeout)

    def deploy(self):
        if not self.options.capella_only:
            super().deploy()

        # Deploy capella cluster(s)
        self.deploy_columnar_instances()
        self.wait_for_columnar_instance_deploy()

        # Update cluster spec file
        self.update_columnar_spec()
        self.update_allowlists()

    def update_allowlists(self):
        logger.info("Updating allowlists for Columnar clusters")
        all_ips = [my_public_ip(), *self.infra_spec.client_ips]
        logger.info(f'Allowing IPs: {pretty_dict(all_ips)}')

        for instance_id in self.instance_ids:
            logger.info(f'Updating allowlist for instance {instance_id}')
            for ip in all_ips:
                self.columnar_api.allow_ip(self.tenant_id, self.project_id, instance_id, f'{ip}/32')

    def deploy_columnar_instances(self):
        instance_sizes = [len(servers) for _, servers in self.infra_spec.clusters]
        node_groups = [servers[0].split(".")[2] for _, servers in self.infra_spec.clusters]
        names = [self.capella_name(c) for c, _ in self.infra_spec.clusters]

        logger.info("Fetching deployment options for Columnar instances.")
        resp = self.columnar_api.get_deployment_options(self.tenant_id, self.csp, self.region)
        raise_for_status(resp)
        deployment_options = resp.json()
        instance_type_options = {c.pop("key"): c for c in deployment_options["compute"]}

        for name, size, node_group in zip(names, instance_sizes, node_groups):
            node_group_info = self.infra_spec.infrastructure_section(node_group)
            instance_type = node_group_info.get("instance_type")

            if not (instance_type_info := instance_type_options.get(instance_type)):
                logger.interrupt(
                    f"Invalid instance type: {instance_type}\n"
                    f"Valid options: {pretty_dict(instance_type_options)}"
                )

            config = {
                "name": name,
                "description": "",
                "provider": self.csp,
                "region": self.region,
                "nodes": size,
                "instanceTypes": {
                    "vcpus": f"{instance_type_info['cpus']}vCPUs",
                    "memory": f"{instance_type_info['memoryInGb']}GB",
                },
                "availabilityZone": "multi" if self.options.multi_az else "single",
                "package": {"key": "enterprise", "timezone": "PT"},
            }

            if self.csp == "aws" and not self.options.multi_az:
                config["zones"] = [self.physical_zone]

            logger.info(f"Deploying Columnar instance with config: {pretty_dict(config)}")

            override_conf = {}
            if ami := self.options.columnar_ami:
                override_conf["image"] = ami
            if agent_hash := self.options.capella_analytics_agent_hash:
                override_conf["agent"] = {"hash": agent_hash}

            if override_conf:
                logger.info(f"Adding overrides to deployment config: {pretty_dict(override_conf)}")
                config["overRide"] = override_conf | {"token": os.getenv("CBC_OVERRIDE_TOKEN")}

            resp = self.create_columnar_instance(config)
            raise_for_status(resp)

            instance_id = resp.json().get("id")
            cluster_id = resp.json().get("clusterId")
            self.deployment_durations[instance_id] = time()
            self.instance_ids.append(instance_id)
            self.cluster_ids.append(cluster_id)

            logger.info(f"Initialised Columnar cluster deployment: {instance_id=}, {cluster_id=}")
            logger.info("Saving Columnar instance and cluster IDs to spec file.")
            self.infra_spec.config.set("controlplane", "columnar_ids", "\n".join(self.instance_ids))
            existing_cluster_ids = self.infra_spec.controlplane_settings.get("cluster_ids", "")
            self.infra_spec.config.set(
                "controlplane", "cluster_ids", existing_cluster_ids + f"\n{cluster_id}"
            )
            self.infra_spec.update_spec_file()

    def create_columnar_instance(self, config: dict) -> requests.Response:
        """Use internal support API to deploy analytics cluster so we can specify zones."""
        url = (
            f"{self.columnar_api.internal_url}/internal/support/"
            f"organizations/{self.tenant_id}/projects/{self.project_id}/instances"
        )

        resp = self.columnar_api._urllib_request(
            url,
            "POST",
            params=json.dumps(config),
            headers=self.columnar_api.cbc_api_request_headers,
        )
        return resp

    def wait_for_columnar_instance_deploy(self):
        timeout_mins = self.capella_timeout
        interval_secs = self.test_config.deployment.capella_poll_interval_secs
        pending_instances = [instance_id for instance_id in self.instance_ids]
        logger.info("Waiting for Columnar instance(s) to be deployed...")
        t0 = time()
        poll_duration = 0
        while pending_instances and (time() - t0) < timeout_mins * 60:
            sleep(interval_secs - poll_duration if poll_duration < interval_secs else 0)
            poll_start = time()

            statuses = []
            for instance_id in pending_instances:
                resp = self.columnar_api.get_specific_columnar_instance(
                    self.tenant_id, self.project_id, instance_id
                )
                raise_for_status(resp)
                resp_payload = resp.json()
                status = resp_payload["data"]["state"]
                logger.info(f"Instance state for {instance_id}: {status}")

                if status == "deploy_failed":
                    logger.error(f"Deployment failed for Columnar instance {instance_id}")
                    exit(1)
                elif status == "healthy":
                    self.deployment_durations[instance_id] = (
                        time() - self.deployment_durations[instance_id]
                    )
                    logger.info(
                        f"Columnar instance {instance_id} deployed successfully after "
                        f"{self.deployment_durations[instance_id]}s"
                    )

                statuses.append(status)

            pending_instances = [
                pending_instances[i] for i, status in enumerate(statuses) if status != "healthy"
            ]

            poll_duration = time() - poll_start

        if pending_instances:
            logger.error(f"Deployment timed out after {timeout_mins} mins")
            exit(1)

        logger.info("Successfully deployed all Columnar instances")
        timing_results = "\n\t".join(
            f"{iid}: [{duration - interval_secs:4.0f} - {duration:4.0f}]s"
            for iid, duration in self.deployment_durations.items()
        )
        logger.info(f"Deployment timings:\n\t{timing_results}")

        with TimeTrackingFile() as t:
            t.update("columnar_instances", self.deployment_durations)

    def destroy(self):
        if not self.options.capella_only:
            # Destroy non-capella resources
            self.terraform_destroy(self.csp)

        # Destroy Columnar instance(s)
        if not self.options.keep_cluster:
            self.destroy_columnar_instance()
            self.wait_for_columnar_instance_destroy()

    def destroy_columnar_instance(self):
        for instance_id in self.instance_ids:
            logger.info(f"Deleting Columnar instance {instance_id}...")
            resp = self.columnar_api.delete_columnar_instance(
                self.tenant_id, self.project_id, instance_id
            )
            raise_for_status(resp)
            logger.info("Columnar instance successfully queued for deletion.")

    def wait_for_columnar_instance_destroy(self):
        logger.info("Waiting for Columnar instances to be destroyed...")

        timeout_mins = self.capella_timeout
        interval_secs = 30
        pending_clusters = [cluster_id for cluster_id in self.cluster_ids]
        t0 = time()
        while pending_clusters and (time() - t0) < timeout_mins * 60:
            sleep(interval_secs)

            still_pending_clusters = []
            for cluster_id, instance_id in zip(pending_clusters, self.instance_ids):
                resp = self.columnar_api.get_cluster_info_internal(cluster_id)
                if resp.status_code != 404:
                    raise_for_status(resp)
                    logger.info(
                        f"Cluster {cluster_id} (for instance {instance_id}) not destroyed yet."
                    )
                    still_pending_clusters.append(cluster_id)

            pending_clusters = still_pending_clusters

        if pending_clusters:
            logger.error(
                f"Timed out after {timeout_mins} mins waiting for "
                "Columnar instance clusters to delete."
            )
        else:
            logger.info("All Columnar instance clusters destroyed.")

    def update_columnar_spec(self):
        """Update the infrastructure spec file with hostnames of Columnar compute nodes."""
        for instance_id, (cluster_label, _) in zip(self.instance_ids, self.infra_spec.clusters):
            resp = self.columnar_api.get_columnar_nodes(instance_id)
            resp.raise_for_status()
            nodes = resp.json()

            hostnames_with_services = []
            for n in nodes:
                hostname = n["config"]["hostname"]
                services = ",".join(s["type"] for s in n["config"]["services"])
                hostnames_with_services.append(f"{hostname}:{services}")

            logger.info(
                f"Cluster nodes for instance {instance_id}: {pretty_dict(hostnames_with_services)}"
            )

            self.infra_spec.config.set(
                "clusters", cluster_label, "\n" + "\n".join(hostnames_with_services)
            )

        self.infra_spec.update_spec_file()


class CapellaModelServicesDeployer(CapellaProvisionedDeployer):
    def deploy(self):
        # Deploy a provisional cluster first
        super().deploy()
        # Now we can deploy the model services
        self.deploy_model_services()

    def destroy(self):
        # First destroy any model services resources
        try:
            self.destroy_model_services()
        except Exception as e:
            logger.error(f"Error while destroying model services: {e}")

        # Now we can destroy the cluster
        return super().destroy()

    def deploy_model_services(self):
        logger.info("Deploying model services...")
        models = self.infra_spec.infrastructure_model_services
        # We need model information from the  model catalog to deploy the models
        catalog_data = self._get_model_catalog()
        deployed_models = []
        # We always want to deploy embedding model first as an LLM with value-added services may
        # have dependency on the embedding model
        for model_kind in ["embedding-generation", "text-generation"]:
            model_config = models.get(model_kind)
            if not model_config:
                continue
            model_name = model_config.get("model_name")
            # We dont have a way to get model by name from the catalog so we need to iterate over
            # the catalog and find the model matching the name
            catalog_model = next(
                (model for model in catalog_data if model.get("modelName") == model_name),
                None,
            )
            if not catalog_model:
                logger.error(f"Model {model_name} not found in the catalog")
                continue

            model_id = model_config.get("model_id")
            if model_id:
                # For working with shared existing models and debugging purposes
                logger.info(f"Skipping deploying {model_name}, using existing model id {model_id}")
                self._store_model_endpoint(model_id, model_kind)
            else:
                with record_time("model_deployment", model_kind):
                    model_id = self.deploy_model(model_kind, model_config, catalog_model)
            deployed_models.append(model_id)

        if deployed_models:
            self.create_model_api_key()
        else:
            # We did not deploy any models, so we log the model catalog data for debugging purposes
            logger.info(f"Model catalog data: {pretty_dict(catalog_data)}")
            raise Exception("No models deployed")

    def _store_model_endpoint(self, model_id: str, model_kind: str):
        model_endpoint = self._get_model_data(model_id).get("network", {}).get("endpoint")
        self.infra_spec.config.set(model_kind, "model_endpoint", model_endpoint)
        self.infra_spec.update_spec_file()

    def deploy_model(self, model_kind: str, model_config: dict, catalog: dict) -> str:
        model_name = model_config.get("model_name")
        logger.info(f"Deploying model {model_name} using catalog entry: {pretty_dict(catalog)}")
        payload = {
            "name": model_name,
            "modelCatalogId": catalog.get("id"),
            "config": {
                "provider": self.csp,
                "region": self.region,
                "multiAZ": self.options.multi_az,
                "compute": {
                    "instanceType": model_config.get("instance_type"),
                    "instanceCount": int(model_config.get("instance_capacity", 1)),
                },
            },
        }

        if model_kind == "embedding-generation":
            payload["parameters"] = {
                "tuning": {"dimensions": self.test_config.ai_services_settings.model_dimensions}
            }

        logger.info(f"Deploying model with payload: {payload}")
        try:
            resp = self.provisioned_api.deploy_model(self.tenant_id, payload)
            resp.raise_for_status()
            hosted_model_id = resp.json().get("id")
            logger.info(f"Hosted model created with id {hosted_model_id}")
            # If we get an id, we want to store it so we can destroy it later even
            # if the rest of the code fails
            self.infra_spec.config.set(model_kind, "model_id", hosted_model_id)
            self.infra_spec.update_spec_file()

            self.wait_for_hosted_model_status(hosted_model_id, "healthy")
            self._store_model_endpoint(hosted_model_id, model_kind)
            return hosted_model_id
        except Exception as e:
            logger.error(f"Error while deploying a hosted model: {e}")
            raise e  # Reraise the exception to stop the deployment

    def destroy_model_services(self):
        logger.info("Destroying model services...")
        models = self.infra_spec.infrastructure_model_services
        # We destroy an llm first before an embedding model, if it exists
        for model_kind in ["text-generation", "embedding-generation"]:
            model_config = models.get(model_kind, {})
            model_id = model_config.get("model_id")
            if not model_id:
                continue

            if not maybe_atoi(model_config.get("can_delete", "true")):
                # Allow using shared models which we should not delete in our automation
                logger.info(f"Skipping destroying {model_kind} model, id: {model_id}")
                continue

            try:
                logger.info(f"Destroying {model_kind} model, id: {model_id}")
                with record_time("model_deletion", model_kind):
                    resp = self.provisioned_api.delete_model(self.tenant_id, model_id)
                    resp.raise_for_status()
                    logger.info(f"Model {model_id} successfully queued for deletion.")
                    self.wait_for_hosted_model_status(model_id, "")
            except Exception as e:
                logger.error(f"Error while destroying model {model_id}: {e}")

    def wait_for_hosted_model_status(self, model_id: str, status: str):
        if status:
            logger.info(f"Waiting for hosted model {model_id} to reach status {status}")
        retries = 0
        status = status.lower()
        interval_secs = 60  # Check for status every minute
        while True:
            model_details = self._get_model_data(model_id)
            model_status = model_details.get("modelConfig", {}).get("status", "").lower()
            if model_status == status:
                logger.info(f"Deployed model: {model_details}")
                return
            if retries % 10 == 0:  # Log model status every 10 minutes
                logger.info(f"Hosted model status: {model_status}")
            if retries >= 60:
                # From current measurements, if a model does not reach a desired state
                # after an hour, it is likely to never reach that state
                raise Exception(
                    f"Hosted model {model_id} failed to reach the desired status {model_details}"
                )

            retries += 1
            sleep(interval_secs)

    def _get_model_data(self, model_id: str) -> dict:
        resp = self.provisioned_api.get_model_details(self.tenant_id, model_id)
        return resp.json().get("data", {})

    def _get_model_catalog(self) -> dict:
        """Get the model catalog from the environment Catalog."""
        logger.info(
            f"Getting model catalog from {self.infra_spec.controlplane_settings['env']} catalog..."
        )
        resp = self.provisioned_api.get_model_catalog()
        return resp.json() or []

    def create_model_api_key(self):
        """Get an API key for a list of model ids."""
        allowed_ips = self._get_allowed_ips()
        for client_ip in self.infra_spec.client_ips:
            allowed_ips.append(f"{client_ip}/32")

        payload = {
            "name": f"model_api_key-{self.uuid}",
            "description": "",
            "expiryDuration": 60 * 60 * 24,  # 1 day in seconds
            "accessPolicy": {
                "allowedIPs": allowed_ips,
            },
            "region": self.region,
        }
        logger.info(f"Creating models API keys with payload: {pretty_dict(payload)}")

        # The API key created will have access to all models in the specified region
        resp = self.provisioned_api.create_model_api_key(self.tenant_id, payload)
        api_key_data = resp.json()
        logger.info(f"Model API key created: {api_key_data}")
        ControlPlaneManager.save_model_api_key(
            api_key_data.get("keyId", ""), api_key_data.get("apiKey", "")
        )


class CapellaAgentMemoryDeployer(CapellaProvisionedDeployer):
    """Deploy an Agent Memory Server (AMS) on top of a provisioned Capella cluster."""

    AMS_DEPLOY_TIMEOUT_MINS = 60
    AMS_POLL_INTERVAL_SECS = 30
    AMS_SETTLE_TIMEOUT_MINS = 15
    AMS_SETTLE_ROUNDS = 3
    API_KEY_ROLES = ["ams_rw", "ams_admin"]
    SPEC_SECTION = "agent_memory"
    BUCKET = "agent-memory"

    # Rate budget at the create-time maximum, so the model budget is not the ceiling
    ADVANCED_CONFIG_DEFAULTS = {"maxRequestsPerMinute": 10000, "maxTokensPerMinute": 10000000}

    # [agent_memory] option name -> create payload advancedConfig field
    ADVANCED_CONFIG_OPTIONS = {
        "summary_token_limit": ("summaryTokenLimit", int),
        "processing_batch_size": ("processingBatchSize", int),
        "max_requests_per_minute": ("maxRequestsPerMinute", int),
        "max_tokens_per_minute": ("maxTokensPerMinute", int),
        "max_concurrent_tasks": ("maxConcurrentTasks", int),
        "per_request_token_limit": ("perRequestTokenLimit", int),
        "idle_sleep_seconds": ("idleSleepSeconds", float),
        "queue_max_size": ("queueMaxSize", int),
        "max_fail_count": ("maxFailCount", int),
        "task_timeout_seconds": ("taskTimeoutSeconds", int),
    }

    def __init__(self, infra_spec: ClusterSpec, options: Namespace):
        super().__init__(infra_spec, options)
        self.ams_spec = self.infra_spec.infrastructure_agent_memory

    def deploy(self):
        # Deploy the backing cluster first
        super().deploy()
        # Now deploy the AMS on top of it
        self.deploy_agent_memory()

    def destroy(self):
        try:
            self.destroy_agent_memory()
        except Exception as e:
            logger.error(f"Error while destroying agent memory server: {e}")

        return super().destroy()

    def _ams_base_url(self, cluster_id: str) -> str:
        return (
            f"{self.provisioned_api.internal_url}/v2/organizations/{self.tenant_id}"
            f"/projects/{self.project_id}/clusters/{cluster_id}/agentmemoryservers"
        )

    def _save_spec_option(self, option: str, value: str):
        self.infra_spec.config.set(self.SPEC_SECTION, option, value)
        self.infra_spec.update_spec_file()
        # ams_spec is a copy of the section taken at init, and later steps read it
        self.ams_spec[option] = value

    def deploy_agent_memory(self):
        logger.info("Deploying agent memory server...")
        cluster_id = self.infra_spec.capella_cluster_ids[0]

        self.create_ams_bucket(cluster_id)
        integration_id = self.create_openai_integration()

        ams_id = self.ams_spec.get("ams_id")
        if ams_id:
            # For working with a pre-created deployment and debugging purposes
            logger.info(f"Skipping AMS creation, using existing AMS id {ams_id}")
            self.wait_for_ams_status(cluster_id, ams_id, "healthy")
        else:
            with record_time("agent_memory_deployment"):
                ams_id = self.create_ams(cluster_id, integration_id)
                self.wait_for_ams_status(cluster_id, ams_id, "healthy")

        self._store_ams_endpoint(cluster_id, ams_id)
        self.add_ams_allowed_cidrs(cluster_id, ams_id)
        self.create_ams_api_keys(cluster_id, ams_id)
        self.wait_for_ams_endpoint()

    def create_ams_bucket(self, cluster_id: str):
        """Create the backing bucket for the AMS deployment (must pre-exist)."""
        bucket = self.ams_spec.get("bucket", self.BUCKET)
        quota = int(self.ams_spec.get("bucket_quota_mb", 1024))
        # Capella rejects replicas=0 (the client library default) with BucketTooFewReplicas
        replicas = int(self.ams_spec.get("bucket_replicas", 1))
        logger.info(f"Creating AMS bucket '{bucket}' (quota {quota}MB, flush enabled)")
        resp = self.provisioned_api.create_bucket(
            self.tenant_id,
            self.project_id,
            cluster_id,
            {"name": bucket, "memoryAllocationInMb": quota, "flush": True, "replicas": replicas},
        )
        if resp is not None and resp.status_code == 422 and "BucketNameExists" in resp.text:
            logger.info(f"Bucket '{bucket}' already exists")
            return
        raise_for_status(resp)

    def create_openai_integration(self) -> str:
        """Create (or reuse) the OpenAI integration referenced by embedding/llm config."""
        if integration_id := self.ams_spec.get("integration_id"):
            logger.info(f"Using existing model integration id {integration_id}")
            return integration_id

        provider_key = os.getenv("PROVIDER_KEY")
        if not provider_key:
            logger.interrupt("PROVIDER_KEY must be set to create the OpenAI integration")

        url = f"{self.provisioned_api.internal_url}/v2/organizations/{self.tenant_id}/integrations"
        payload = {
            "integrationType": "openAI",
            # The control plane only accepts alphanumeric integration names
            "name": f"amsopenai{self.uuid}",
            "data": {"key": provider_key},
        }
        logger.info("Creating OpenAI integration for AMS")
        resp = self.provisioned_api.do_internal_request(url, "POST", json.dumps(payload))
        raise_for_status(resp)
        integration_id = resp.json().get("id")
        logger.info(f"Created integration id {integration_id}")
        self._save_spec_option("integration_id", integration_id)
        self._save_spec_option("integration_created", "true")
        return integration_id

    def _build_create_payload(self, integration_id: str) -> dict:
        advanced = dict(self.ADVANCED_CONFIG_DEFAULTS)
        for option, (field, cast) in self.ADVANCED_CONFIG_OPTIONS.items():
            if (value := self.ams_spec.get(option)) is not None:
                advanced[field] = cast(value)

        config = {
            "nodeConfig": {
                "instanceType": self.ams_spec.get("instance_type", "small"),
                "nodeCount": int(self.ams_spec.get("instance_capacity", 1)),
            },
            "bucket": self.ams_spec.get("bucket", self.BUCKET),
            "memoryBlockTTL": None,
            "embedding": {
                "integrationId": integration_id,
                "model": self.ams_spec.get("embedding_model", "text-embedding-3-small"),
            },
            "llm": {
                "integrationId": integration_id,
                "model": self.ams_spec.get("llm_model", "gpt-4o-mini"),
            },
            "semanticExtraction": {
                "enabled": bool(maybe_atoi(self.ams_spec.get("semantic_extraction", "true")))
            },
            "advancedConfig": advanced,
        }
        if ttl := self.ams_spec.get("memory_block_ttl"):
            config["memoryBlockTTL"] = int(ttl)

        return {
            "name": f"perf-ams-{self.uuid}",
            "description": "perfrunner Agent Memory deployment",
            "config": config,
        }

    def create_ams(self, cluster_id: str, integration_id: str) -> str:
        payload = self._build_create_payload(integration_id)
        logger.info(f"Creating AMS with payload: {pretty_dict(payload)}")
        resp = self.provisioned_api.do_internal_request(
            self._ams_base_url(cluster_id), "POST", json.dumps(payload)
        )
        raise_for_status(resp)
        ams_id = resp.json().get("id")
        logger.info(f"AMS created with id {ams_id}")
        # Store the id immediately so destroy works even if the rest fails
        self._save_spec_option("ams_id", ams_id)
        return ams_id

    def get_ams(self, cluster_id: str, ams_id: str) -> dict:
        resp = self.provisioned_api.do_internal_request(
            f"{self._ams_base_url(cluster_id)}/{ams_id}", "GET"
        )
        if resp is None or resp.status_code == 404:
            return {}
        raise_for_status(resp)
        return resp.json().get("data", {})

    def wait_for_ams_status(self, cluster_id: str, ams_id: str, status: str):
        """Poll the AMS record until it reaches `status` ('' = wait for 404/gone)."""
        timeout_mins = int(self.ams_spec.get("deploy_timeout_mins", self.AMS_DEPLOY_TIMEOUT_MINS))
        logger.info(f"Waiting for AMS {ams_id} to reach status '{status or 'deleted'}'")
        t0 = time()
        while time() - t0 < timeout_mins * 60:
            data = self.get_ams(cluster_id, ams_id)
            current = data.get("status", "").lower()
            if current == status:
                logger.info(f"AMS {ams_id} reached status '{status or 'deleted'}'")
                return
            if current in ("deploymentfailed", "destroyfailed"):
                raise Exception(f"AMS {ams_id} entered terminal status {current}: {data}")
            logger.info(f"AMS status: {current or 'gone'}")
            sleep(self.AMS_POLL_INTERVAL_SECS)

        raise Exception(
            f"Timed out after {timeout_mins} mins waiting for AMS "
            f"{ams_id} to reach status '{status or 'deleted'}'"
        )

    def _store_ams_endpoint(self, cluster_id: str, ams_id: str):
        endpoint = self.get_ams(cluster_id, ams_id).get("network", {}).get("endpoint", "")
        logger.info(f"AMS endpoint: {endpoint}")
        self._save_spec_option("endpoint", endpoint)

    @staticmethod
    def _probe_health(ip: str, host: str, path: str) -> str:
        """GET `path` from one load balancer node, returning the status code or error."""
        # Readiness probe only (no credentials sent), so the cert is not verified
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        try:
            with socket.create_connection((ip, 443), timeout=10) as sock:
                with ctx.wrap_socket(sock, server_hostname=host) as tls:
                    # The WAF rejects requests without a User-Agent (403)
                    request = (
                        f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: perfrunner\r\n"
                        "Accept: */*\r\nConnection: close\r\n\r\n"
                    )
                    tls.sendall(request.encode())
                    status_line = tls.recv(128).split(b"\r\n", 1)[0].decode()
            return status_line.split()[1]
        except (OSError, IndexError) as e:
            return type(e).__name__

    def wait_for_ams_endpoint(self):
        """Wait until every load balancer node behind the endpoint routes to the AMS."""
        endpoint = self.ams_spec.get("endpoint", "")
        url = urlparse(endpoint)
        host, path = url.hostname, f"{url.path.rstrip('/')}/health"
        if not host:
            raise Exception(f"No AMS endpoint to probe, got {endpoint!r}")
        timeout_mins = float(self.ams_spec.get("settle_timeout_mins", self.AMS_SETTLE_TIMEOUT_MINS))
        logger.info(f"Waiting for every load balancer node to route {endpoint}")
        good_rounds, statuses = 0, {}
        t0 = time()
        while time() - t0 < timeout_mins * 60:
            try:
                addresses = socket.getaddrinfo(host, 443, socket.AF_INET)
                ips = sorted({address[4][0] for address in addresses})
                statuses = {ip: self._probe_health(ip, host, path) for ip in ips}
            except socket.gaierror as e:
                statuses = {host: type(e).__name__}
            good_rounds = good_rounds + 1 if set(statuses.values()) == {"200"} else 0
            if good_rounds >= self.AMS_SETTLE_ROUNDS:
                logger.info(f"AMS endpoint is served by all nodes: {statuses}")
                return
            logger.info(f"AMS endpoint node status: {statuses}")
            sleep(10)

        raise Exception(
            f"Timed out after {timeout_mins} mins waiting for every load balancer node "
            f"to route {endpoint}: {statuses}"
        )

    def add_ams_allowed_cidrs(self, cluster_id: str, ams_id: str):
        """Add allowed CIDRs, if any, to the AMS WAF allowlist."""
        cidrs = [cidr.strip() for cidr in self.ams_spec.get("allowed_cidrs", "").split(",")]
        url = f"{self._ams_base_url(cluster_id)}/{ams_id}/allowedcidrs"
        for cidr in filter(None, cidrs):
            resp = self.provisioned_api.do_internal_request(
                url, "POST", json.dumps({"cidr": cidr})
            )
            if resp is not None and resp.ok:
                logger.info(f"AMS allowlist: added {cidr}")
            else:
                code = resp.status_code if resp is not None else "n/a"
                body = resp.text[:200] if resp is not None else ""
                logger.warning(f"Could not add {cidr} to AMS allowlist (status {code}): {body}")

    def create_ams_api_keys(self, cluster_id: str, ams_id: str):
        """Create one API key per role tier and persist the one-time secrets."""
        url = f"{self._ams_base_url(cluster_id)}/{ams_id}/apikeys"
        for role in self.API_KEY_ROLES:
            payload = {
                "name": f"perf-{role}-{self.uuid}",
                "description": f"perfrunner {role} key",
                "expiry": int(self.ams_spec.get("api_key_expiry_days", 7)),
                "accessPolicy": {"roles": [role]},
            }
            resp = self.provisioned_api.do_internal_request(url, "POST", json.dumps(payload))
            raise_for_status(resp)
            key_data = resp.json()
            # The secret is shown exactly once, never log it
            logger.info(f"AMS API key created: role={role} id={key_data.get('id')}")
            ControlPlaneManager.save_ams_api_key(
                role, key_data.get("id", ""), key_data.get("apiKeySecret", "")
            )

    def destroy_agent_memory(self):
        try:
            self.destroy_ams()
        finally:
            # Deleting an AMS that never reached healthy currently fails, and that must
            # not strand the integration created for it
            self.destroy_model_integration()

    def destroy_ams(self):
        logger.info("Destroying agent memory server...")
        ams_id = self.ams_spec.get("ams_id")
        cluster_id = (
            self.infra_spec.capella_cluster_ids[0] if self.infra_spec.capella_cluster_ids else ""
        )
        if not ams_id or not cluster_id:
            logger.info("No AMS id recorded in the spec - nothing to destroy")
            return

        if not maybe_atoi(self.ams_spec.get("can_delete", "true")):
            # Allow using shared deployments which we should not delete in our automation
            logger.info(f"Skipping destroying AMS {ams_id}")
            return

        with record_time("agent_memory_deletion"):
            resp = self.provisioned_api.do_internal_request(
                f"{self._ams_base_url(cluster_id)}/{ams_id}", "DELETE"
            )
            if resp is not None and resp.status_code == 404:
                logger.info(f"AMS {ams_id} already gone")
            else:
                raise_for_status(resp)
                self.wait_for_ams_status(cluster_id, ams_id, "")

    def destroy_model_integration(self):
        integration_id = self.ams_spec.get("integration_id")
        # A reused integration may back other deployments, so only delete our own
        if not integration_id or not maybe_atoi(self.ams_spec.get("integration_created", "false")):
            return

        url = (
            f"{self.provisioned_api.internal_url}/v2/organizations/{self.tenant_id}"
            f"/integrations/{integration_id}"
        )
        resp = self.provisioned_api.do_internal_request(url, "DELETE")
        if resp is None or not resp.ok:
            logger.warning(f"Could not delete integration {integration_id}")
        else:
            logger.info(f"Deleted model integration {integration_id}")


# CLI args.
def get_args():
    parser = ArgumentParser()

    parser.add_argument(
        "-c", "--cluster", required=True, help="the path to a infrastructure specification file"
    )
    parser.add_argument(
        "--test-config", required=False, help="the path to the test configuration file"
    )
    parser.add_argument("--verbose", action="store_true", help="enable verbose logging")
    parser.add_argument("-r", "--region", help="the cloud region")
    parser.add_argument("-pz", "-z", "--physical-zone", help="the physical cloud zone")
    parser.add_argument("-lz", "--logical-zone", help="the logical cloud zone")
    parser.add_argument("--cluster-image", help="Image/AMI name to use for cluster nodes")
    parser.add_argument("--client-image", help="Image/AMI name to use for client nodes")
    parser.add_argument("--utility-image", help="Image/AMI name to use for utility nodes")
    parser.add_argument("--sgw-image", help="Image/AMI name to use for sync gateway nodes")
    parser.add_argument("--kafka-image", help="Image/AMI name to use for Kafka nodes")
    parser.add_argument("--capella-public-api-url", help="public API URL for Capella environment")
    parser.add_argument("--capella-tenant", help="tenant ID for Capella deployment")
    parser.add_argument("--capella-project", help="project ID for Capella deployment")
    parser.add_argument("--capella-cb-version", help="cb version to use for Capella deployment")
    parser.add_argument("--capella-sgw-version", help="SGW version to use for Capella deployment")
    parser.add_argument("--capella-ami", help="custom AMI to use for Capella deployment")
    parser.add_argument(
        "--capella-backup-ami", help="custom backup/restore AMI to use for Capella deployment"
    )
    parser.add_argument(
        "--capella-sgw-ami", help="custom AMI to use for App Services Capella Deployment"
    )
    parser.add_argument("--columnar-ami", help="custom AMI to use for Columnar deployment")
    parser.add_argument(
        "--capella-operational-agent-hash",
        help="agent hash to use for Capella Operational cluster deployment",
    )
    parser.add_argument(
        "--capella-analytics-agent-hash",
        help="agent hash to use for Capella Analytics cluster deployment",
    )
    parser.add_argument(
        "--capella-backup-agent-hash",
        help="backup/restore agent hash to use for Capella deployment",
    )
    parser.add_argument("--release-id", help="release id for managing releases")
    parser.add_argument(
        "--vpc-peering", action="store_true", help="enable VPC peering for Capella deployment"
    )
    parser.add_argument(
        "--capella-timeout",
        type=int,
        default=20,
        help="Timeout (minutes) for Capella deployment when using internal API",
    )
    parser.add_argument(
        "--disable-autoscaling",
        action="store_true",
        help="Disable cluster auto-scaling for Capella clusters by creating a "
        "deployment circuit breaker for the cluster.",
    )
    parser.add_argument(
        "--keep-cluster",
        action="store_true",
        help="Don't destroy cluster, only the clients and utilities",
    )
    parser.add_argument(
        "--capella-only",
        action="store_true",
        help="Only deploy Capella resources. Will not deploy perf client or utility nodes.",
    )
    parser.add_argument("-t", "--tag", help="Global tag for launched instances.")
    parser.add_argument(
        "--enable-disk-autoscaling",
        action="store_true",
        default=True,
        help="Enables Capella disk autoscaling",
    )
    parser.add_argument(
        "--multi-az",
        action="store_true",
        default=False,
        help="Deploy Capella cluster to multiple Availability Zones",
    )
    parser.add_argument("override", nargs="*", help="custom cluster and/or test settings")

    return parser.parse_args()


def destroy():
    args = get_args()
    infra_spec = ClusterSpec()
    infra_spec.parse(fname=args.cluster, override=args.override)

    if infra_spec.cloud_provider != 'capella':
        deployer = CloudVMDeployer(infra_spec, args)
    elif infra_spec.app_services == 'true':
        deployer = AppServicesDeployer(infra_spec, args)
    elif infra_spec.columnar_infrastructure:
        if prov_cluster := infra_spec.prov_cluster_in_columnar_test:
            infra_spec.set_active_clusters_by_name([prov_cluster])
            CapellaProvisionedDeployer(infra_spec, args).destroy()
            infra_spec.set_inactive_clusters_by_name([prov_cluster])
            args.capella_only = True
        deployer = CapellaColumnarDeployer(infra_spec, args)
    elif infra_spec.has_model_services_infrastructure:
        deployer = CapellaModelServicesDeployer(infra_spec, args)
    elif infra_spec.has_agent_memory_infrastructure:
        deployer = CapellaAgentMemoryDeployer(infra_spec, args)
    else:
        deployer = CapellaProvisionedDeployer(infra_spec, args)

    deployer.destroy()

    if infra_spec.cloud_provider == "capella" and infra_spec.app_services != "true":
        cp_prepper = ControlPlaneManager(
            infra_spec,
            args.capella_public_api_url,
            args.capella_tenant,
            args.capella_project,
        )
        cp_prepper.save_org_id()
        cp_prepper.clean_up_api_keys()
        if not args.keep_cluster:
            cp_prepper.save_project_id(False)
            cp_prepper.clean_up_project()


def main():
    args = get_args()
    infra_spec = ClusterSpec()
    infra_spec.parse(fname=args.cluster, override=args.override)

    # validate csp region and zone args
    args.region, args.physical_zone, args.logical_zone = validate_csp_geo(
        infra_spec.csp, args.region, args.physical_zone, args.logical_zone
    )
    logger.info(f"Cloud location args: {args.region=}, {args.physical_zone=}, {args.logical_zone=}")
    assert not (args.physical_zone and args.logical_zone), (
        "Only physical zone OR logical zone should be set, not both."
    )

    if infra_spec.cloud_provider != 'capella':
        deployer = CloudVMDeployer(infra_spec, args)
    else:
        if not args.physical_zone:
            # Capella clusters are deployed in a separate AWS account to clients and utilities,
            # and we don't know what the logical <-> physical zone mapping is, so to guarantee
            # that infrastructure is being deployed in the same zone we must use physical zones
            # not logical ones.
            logger.interrupt(
                "Cannot provide logical cloud zone for Capella tests, "
                "provide a physical zone instead."
            )

        cp_prepper = ControlPlaneManager(
            infra_spec,
            args.capella_public_api_url,
            args.capella_tenant,
            args.capella_project,
            args.tag,
        )
        cp_prepper.save_org_id()
        cp_prepper.save_api_keys()
        cp_prepper.save_project_id()

        if infra_spec.app_services == "true":
            deployer = AppServicesDeployer(infra_spec, args)
        elif infra_spec.columnar_infrastructure:
            if prov_cluster := infra_spec.prov_cluster_in_columnar_test:
                infra_spec.set_active_clusters_by_name([prov_cluster])
                CapellaProvisionedDeployer(infra_spec, args).deploy()
                infra_spec.set_inactive_clusters_by_name([prov_cluster])
                args.capella_only = True
            deployer = CapellaColumnarDeployer(infra_spec, args)
        elif infra_spec.has_model_services_infrastructure:
            deployer = CapellaModelServicesDeployer(infra_spec, args)
        elif infra_spec.has_agent_memory_infrastructure:
            deployer = CapellaAgentMemoryDeployer(infra_spec, args)
        else:
            deployer = CapellaProvisionedDeployer(infra_spec, args)

    deployer.deploy()
    # Log the timing data at the end of the deployment
    with TimeTrackingFile() as t:
        t.log_content()
