import json


def get_api_credentials(secrets_client, secret_name, logger):
    """
    Retrieve API credentials from AWS Secrets Manager.
    """
    try:
        response = secrets_client.get_secret_value(SecretId=secret_name)
        secret_data = json.loads(response["SecretString"])

        return secret_data

    except Exception as e:
        logger.error(f"Error retrieving credentials: {str(e)}")
        raise
