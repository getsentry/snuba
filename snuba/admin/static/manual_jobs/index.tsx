import Client from "SnubaAdmin/api_client";
import { Table } from "SnubaAdmin/table";
import React, { useEffect, useState } from "react";
import { Button } from "@sentry/scraps/button";
import { Flex, Stack } from "@sentry/scraps/layout";
import { closeModal, openModal } from "@sentry/scraps/modal";
import { Select } from "@sentry/scraps/select";
import { Text } from "@sentry/scraps/text";
import { TextArea } from "@sentry/scraps/textarea";

function ViewCustomJobs(props: { api: Client }) {
  const [jobSpecs, setJobSpecs] = useState<JobSpecMap>({});

  const [jobTypes, setJobTypes] = useState<string[]>([]);
  const [selectedJobType, setSelectedJobType] = useState<string | null>(null);
  const [paramsText, setParamsText] = useState<string>("");
  const [runResult, setRunResult] = useState<string>("");
  const [lastRunJobId, setLastRunJobId] = useState<string>("");

  useEffect(() => {
    props.api.listJobSpecs().then((res) => {
      setJobSpecs(res);
    });
    props.api.listJobTypes().then((res) => {
      setJobTypes(res);
    });
    // The logs modal lives at the app root, so close it when leaving the page.
    return () => closeModal();
  }, []);

  function updateJobStatus(jobId: string, new_status: string): any {
    const updatedJobs = Object.fromEntries(Object.entries(jobSpecs).map(([mapJobId, job]) => {
      if (job.spec.job_id === jobId) {
        return [mapJobId, {
          ...job,
          status: new_status,
        }];
      }
      return [mapJobId, job];
    }));
    setJobSpecs(updatedJobs);
  }

  function openLogsModal(jobId: string) {
    props.api.getJobLogs(jobId).then((logs) => {
      openModal(
        ({ Header, Body }) => (
          <>
            <Header closeButton>
              <strong>Job Logs for {jobId}</strong>
            </Header>
            <Body>
              {logs.map((log, i) => <pre key={i} style={{ margin: 0 }}>{log}</pre>)}
            </Body>
          </>
        ),
        { modalCss: { width: "95vw", maxWidth: "none" } }
      );
    });
  }

  function runButtonForJobId(status: string, jobId: string) {
    if (status === "not_started") {
      return <Button size="sm" onClick={() => props.api.runJob(jobId).then((newStatus: String) => updateJobStatus(jobId, newStatus.toString()))}>Run</Button>;
    }
    return <>
      <Button disabled>Not Available</Button>
      <Button size="sm" onClick={() => openLogsModal(jobId)}>View Logs</Button>
    </>;
  }

  function runSelectedJobType() {
    if (!selectedJobType) {
      return;
    }
    let params: { [key: string]: any } = {};
    if (paramsText.trim() !== "") {
      try {
        params = JSON.parse(paramsText);
      } catch (e) {
        setRunResult("Invalid JSON params: " + e);
        return;
      }
    }
    setRunResult("Running " + selectedJobType + "...");
    setLastRunJobId("");
    props.api
      .runJobByType(selectedJobType, params)
      .then((res) => {
        setRunResult(`${selectedJobType} finished with status: ${res.status}`);
        setLastRunJobId(res.job_id);
      })
      .catch((err) => {
        setRunResult("Error: " + err.message);
        // A failed run still has logs in Redis if it got a job id.
        if (err.jobId) {
          setLastRunJobId(err.jobId);
        }
      });
  }

  function jobSpecsAsRows() {
    return Object.entries(jobSpecs).map(([_, job_info]) => {
      return [
        job_info.spec.job_id,
        job_info.spec.job_type,
        JSON.stringify(job_info.spec.params),
        job_info.status,
        runButtonForJobId(job_info.status, job_info.spec.job_id),
      ];
    });
  }

  return (
    <>
      <Stack gap="xl" style={{ marginBottom: 24 }}>
        <Text bold>Run a job (no manifest entry needed)</Text>
        <div style={{ maxWidth: 480 }}>
          <Text as="label" htmlFor="manual-job-type" size="md" bold>
            Job type
          </Text>
          <Select
            id="manual-job-type"
            placeholder="Select a job to run"
            options={jobTypes.map((jobType) => ({ value: jobType, label: jobType }))}
            value={selectedJobType}
            onChange={(option) => setSelectedJobType(option.value)}
            searchable
          />
        </div>
        <div style={{ maxWidth: 480 }}>
          <Text as="label" htmlFor="manual-job-params" size="md" bold>
            Params (JSON, optional)
          </Text>
          <TextArea
            id="manual-job-params"
            placeholder='{"key": "value"}'
            value={paramsText}
            onChange={(e) => setParamsText(e.currentTarget.value)}
            autosize
            rows={2}
          />
        </div>
        <Flex gap="xl" align="center" wrap="wrap">
          <Button variant="primary" onClick={runSelectedJobType} disabled={!selectedJobType}>Run job</Button>
          {lastRunJobId !== "" && (
            <Button onClick={() => openLogsModal(lastRunJobId)}>View Logs</Button>
          )}
        </Flex>
        {runResult !== "" && <Text as="p">{runResult}</Text>}
      </Stack>
      <div>
        <Table
          headerData={["ID", "Job Type", "Params", "Status", "Execute"]}
          rowData={jobSpecsAsRows()}
        />
      </div>
    </>
  );
}

export default ViewCustomJobs;
