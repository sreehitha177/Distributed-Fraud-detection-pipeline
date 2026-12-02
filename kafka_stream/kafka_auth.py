"""Shared Kafka authentication settings for local Kafka and Amazon MSK."""
from kafka.sasl.oauth import AbstractTokenProvider

PLAINTEXT = "plaintext"
MSK_IAM = "msk-iam"


class MSKIAMTokenProvider(AbstractTokenProvider):
    """Generate temporary IAM authentication tokens for Python Kafka clients."""

    def __init__(self, aws_region):
        self.aws_region = aws_region

    def token(self):
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

        token, _ = MSKAuthTokenProvider.generate_auth_token(self.aws_region)
        return token


def add_auth_arguments(parser):
    parser.add_argument(
        "--kafka-auth", choices=(PLAINTEXT, MSK_IAM), default=PLAINTEXT,
        help="Use plaintext local Kafka or IAM-authenticated Amazon MSK",
    )
    parser.add_argument(
        "--aws-region",
        help="AWS Region for MSK IAM authentication, for example us-east-2",
    )


def validate_auth_arguments(parser, args):
    if args.kafka_auth == MSK_IAM and not (args.aws_region or "").strip():
        parser.error("--aws-region is required when --kafka-auth=msk-iam")
    if args.kafka_auth == PLAINTEXT and args.aws_region is not None:
        parser.error("--aws-region is only valid when --kafka-auth=msk-iam")


def spark_kafka_options(authentication):
    """Return Spark Kafka source options for the selected authentication mode."""
    if authentication == PLAINTEXT:
        return {}
    if authentication != MSK_IAM:
        raise ValueError(f"Unknown Kafka authentication mode: {authentication}")
    return {
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "AWS_MSK_IAM",
        "kafka.sasl.jaas.config": (
            "software.amazon.msk.auth.iam.IAMLoginModule required;"
        ),
        "kafka.sasl.client.callback.handler.class": (
            "software.amazon.msk.auth.iam.IAMClientCallbackHandler"
        ),
    }


def kafka_python_producer_options(authentication, aws_region=None):
    """Return kafka-python producer options for the selected authentication mode."""
    if authentication == PLAINTEXT:
        return {}
    if authentication != MSK_IAM:
        raise ValueError(f"Unknown Kafka authentication mode: {authentication}")
    if not (aws_region or "").strip():
        raise ValueError("AWS Region is required for MSK IAM authentication")

    return {
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "OAUTHBEARER",
        "sasl_oauth_token_provider": MSKIAMTokenProvider(aws_region.strip()),
    }


def configure_spark_kafka_reader(reader, authentication):
    for name, value in spark_kafka_options(authentication).items():
        reader = reader.option(name, value)
    return reader
