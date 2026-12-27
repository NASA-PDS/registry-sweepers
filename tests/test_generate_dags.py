import json
import subprocess
import sys
from unittest.mock import call

import pytest
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import ClientError
from botocore.exceptions import NoCredentialsError

from terraform import generate_dags


@pytest.mark.parametrize(
    "bucket, uploads",
    [
        pytest.param("", [], id="local-only"),
        pytest.param("pds-airflow", [None, None, None], id="success"),
        pytest.param("pds-airflow", [None, NoCredentialsError(), None], id="botocore-error"),
        pytest.param("pds-airflow", [S3UploadFailedError("AccessDenied"), None, None], id="upload-error"),
        pytest.param(
            "pds-airflow",
            [ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject"), S3UploadFailedError("Forbidden"), None],
            id="multiple-errors",
        ),
    ],
)
def test_generate_dags(tmp_path, monkeypatch, mocker, capsys, bucket, uploads):
    """Finish every DAG before reporting any upload failures to the caller."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["generate_dags.py"])
    env_file = tmp_path / "generate_dags.env"
    monkeypatch.setattr(generate_dags, "ENV_FILE", env_file)
    env_file.write_text(
        'ECS_CLUSTER_NAME=pds-nucleus-ecs\nECS_SUBNETS=["subnet-test"]\nECS_SECURITY_GROUPS=["sg-test"]\n'
        f"DAGS_S3_BUCKET={bucket}\nDAGS_S3_ROOT_PREFIX=dags\n"
    )
    nodes = ["atm", "en", "img"]
    tasks = {node: f"arn:aws:ecs:us-west-2:example:task-definition/pds-{node}:1" for node in nodes}
    logs = {node: f"/ecs/pds-{node}" for node in nodes}
    mocker.patch.object(
        subprocess, "run", side_effect=[subprocess.CompletedProcess([], 0, json.dumps(data)) for data in (tasks, logs)]
    )
    client = mocker.patch.object(generate_dags.boto3, "client")
    upload = client.return_value.upload_file
    upload.side_effect = uploads

    if any(uploads):
        with pytest.raises(SystemExit) as exc:
            generate_dags.main()
        assert exc.value.code == 1
    else:
        generate_dags.main()

    files = [f"PDS_{node.upper()}-sweeper.py" for node in nodes]
    assert sorted(path.name for path in tmp_path.glob("*.py")) == files
    if not bucket:
        client.assert_not_called()
        return

    keys = [f"dags/PDS_{node.upper()}/{name}" for node, name in zip(nodes, files)]
    assert upload.call_args_list == [call(name, bucket, key) for name, key in zip(files, keys)]
    stdout, stderr = capsys.readouterr()
    for name, key, error in zip(files, keys, uploads):
        assert (name in stderr) == bool(error)
        assert (f"Uploaded to s3://{bucket}/{key}" in stdout) == (error is None)
