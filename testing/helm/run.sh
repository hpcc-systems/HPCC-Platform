#!/bin/bash
scriptdir="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
options="--set global.image.version=someversion --set global.image.pullPolicy=Always"
hpccchart=$scriptdir/../../helm/hpcc
failed=0

assert_contains() {
   local file=$1
   local pattern=$2
   local message=$3

   if ! grep -q -- "$pattern" "$file"
   then
      echo "$message"
      failed=1
   fi
}

assert_not_contains() {
   local file=$1
   local pattern=$2
   local message=$3

   if grep -q -- "$pattern" "$file"
   then
      echo "$message"
      failed=1
   fi
}

assert_volume_contains() {
   local file=$1
   local name=$2
   local pattern=$3
   local message=$4

   if ! awk -v name="$name" -v pattern="$pattern" '
      {
         if (check_next) { if (index($0, pattern)) found=1; check_next=0 }
         line=$0
         sub(/^[[:space:]]*/, "", line)
         if (line == "- name: " name) check_next=1
      }
      END { exit !found }
   ' "$file"
   then
      echo "$message"
      failed=1
   fi
}

assert_embedded_job_volume_contains() {
   local file=$1
   local job=$2
   local instance=$3
   local volume=$4
   local mount_path=$5
   local storage_class=$6
   local storage_size=$7
   local message=$8

   if ! awk -v job="$job" -v instance="$instance" -v volume="$volume" \
      -v mount_path="$mount_path" -v storage_class="$storage_class" -v storage_size="$storage_size" '
      function finish_volume() {
         if (checking_volume && item_name && item_claim && item_storage_class && item_storage_size)
            has_volume=1
         checking_volume=item_name=item_claim=item_storage_class=item_storage_size=0
      }
      function finish_job() {
         finish_volume()
         if (in_job && has_instance && has_mount && has_volume)
            found=1
      }
      /^  [^ ]+\.yaml: [|]-$/ {
         finish_job()
         in_job=($0 == "  " job ": |-")
         has_instance=has_mount=has_volume=0
         in_mounts=in_volumes=checking_volume=next_mount_name=0
         next
      }
      in_job {
         line=$0
         sub(/^[[:space:]]*/, "", line)
         if (line == "instanceOf: " instance)
            has_instance=1
         if ($0 ~ /^[[:space:]]*volumeMounts:[[:space:]]*$/)
            in_mounts=1
         else if ($0 ~ /^[[:space:]]*volumes:[[:space:]]*$/) {
            in_mounts=0
            in_volumes=1
            volume_indent=match($0, /[^[:space:]]/) - 1
         }
         if (in_mounts && (line == "- mountPath: " mount_path || line == "- mountPath: \"" mount_path "\""))
            next_mount_name=1
         else if (in_mounts && next_mount_name) {
            if (line == "name: " volume)
               has_mount=1
            next_mount_name=0
         }
         if (in_volumes) {
            indent=match($0, /[^[:space:]]/) - 1
            if (indent == volume_indent && line ~ /^- /) {
               finish_volume()
               checking_volume=1
            }
            if (checking_volume) {
               if (line == "name: " volume)
                  item_name=1
               if (line == "volumeClaimTemplate:")
                  item_claim=1
               if (line == "storageClassName: " storage_class ||
                   line == "storageClassName: \"" storage_class "\"")
                  item_storage_class=1
               if (line == "storage: " storage_size)
                  item_storage_size=1
            }
         }
      }
      END {
         finish_job()
         exit !found
      }
   ' "$file"
   then
      echo "$message"
      failed=1
   fi
}

helm version
echo Testing image version rendering
if ! bash "$scriptdir/image-versions.sh"; then
   failed=1
fi
echo Testing unmodified values file
helm lint $hpccchart ${options} > results.txt 2> errors.txt
if [ $? -ne 0 ]
then
   echo Unmodified failed
   cat errors.txt
   cat results.txt
   failed=1
fi

echo Testing pod fsGroup opt-in
helm template $hpccchart ${options} > results.txt 2> errors.txt
if [ $? -ne 0 ]
then
   echo Default fsGroup render failed
   cat errors.txt
   failed=1
else
   assert_not_contains results.txt "fsGroup:" "Default render unexpectedly set pod fsGroup"
fi

helm template $hpccchart ${options} --set global.user.fsGroup=true > results.txt 2> errors.txt
if [ $? -ne 0 ]
then
   echo Enabled fsGroup render failed
   cat errors.txt
   failed=1
else
   assert_contains results.txt "fsGroup: 10001" "Enabled fsGroup did not default to the HPCC GID"
   assert_contains results.txt "fsGroupChangePolicy: OnRootMismatch" "fsGroupChangePolicy was not rendered"
fi

helm template $hpccchart ${options} --set global.user.gid=12345 --set global.user.fsGroup=true > results.txt 2> errors.txt
if [ $? -ne 0 ]
then
   echo Custom GID fsGroup render failed
   cat errors.txt
   failed=1
else
   assert_contains results.txt "fsGroup: 12345" "Enabled fsGroup did not use the configured HPCC GID"
fi

helm template $hpccchart ${options} --set global.user.fsGroup=false > results.txt 2> errors.txt
if [ $? -ne 0 ]
then
   echo Disabled fsGroup render failed
   cat errors.txt
   failed=1
else
   assert_not_contains results.txt "fsGroup:" "Disabled fsGroup was unexpectedly rendered"
fi

echo Running valid tests...
for file in $scriptdir/tests/*.yaml
do
   helm lint $hpccchart ${options} --values $file > results.txt 2> errors.txt
   if [ $? -ne 0 ]
   then
      echo $file failed
      cat errors.txt
      cat results.txt
      failed=1
   else
      helm template $hpccchart ${options} --values $file > results.txt 2> errors.txt
      if [ $? -ne 0 ]
      then
         echo $file failed
         cat errors.txt
         cat results.txt
         failed=1
      else
             base=$(basename "$file" .yaml)
             if [[ "$base" == "aliasprefixcollision" ]]; then
                # skipped alias must not consume an alias number; mounts must match volumes
                assert_contains results.txt "name: data-volume-alias-1" "$file did not render data-volume-alias-1"
                assert_not_contains results.txt "name: data-volume-alias-2" "$file unexpectedly rendered data-volume-alias-2"
             fi
             if [[ "$base" == "dali-split-owner" ]]; then
                assert_contains results.txt "kind: StatefulSet" "$file did not render a Dali StatefulSet"
                assert_contains results.txt "name: splitdali" "$file did not render the split Dali"
                assert_contains results.txt "name: hpcc-dali" "$file did not render the Dali service account"
                assert_contains results.txt "--daliServers=splitdali:7070" "$file did not use the local Dali endpoint"
                assert_not_contains results.txt "kind: Deployment" "$file unexpectedly rendered an application Deployment"
             elif [[ "$base" == "dali-split-app" ]]; then
                assert_contains results.txt "kind: Deployment" "$file did not render an application Deployment"
                assert_contains results.txt "name: eclwatch" "$file did not render the application"
                assert_contains results.txt "--daliServers=splitdali:7070" "$file did not use the external Dali endpoint"
                assert_not_contains results.txt "--daliServers=localdali:7070" "$file unexpectedly used the disabled local Dali endpoint"
             fi
             if [[ "$base" =~ ^component-config-sasha-([^-]+)-(enabled|disabled)$ ]]; then
                service="${BASH_REMATCH[1]}"
                state="${BASH_REMATCH[2]}"
                configmap_name="sasha-${service}-configmap-volume"
                mount_path="/etc/component-configs/sasha-${service}"

                if [[ "$state" == "enabled" ]]; then
                   assert_contains results.txt "$mount_path" "$file did not mount $mount_path for $service enabled"
                   assert_contains results.txt "name: $configmap_name" "$file did not render $configmap_name for $service enabled"
                else
                   assert_not_contains results.txt "$mount_path" "$file unexpectedly mounted $mount_path for $service disabled"
                   assert_not_contains results.txt "name: $configmap_name" "$file unexpectedly rendered $configmap_name for $service disabled"
                fi
             elif [[ "$base" == "roxie-storage-planes" ]]; then
                assert_contains results.txt "directAccessPlanes:" "$file did not render directAccessPlanes"
                assert_contains results.txt "- direct-plane-alpha" "$file did not render the first direct-access plane"
                assert_contains results.txt "- direct-plane-beta" "$file did not render the second direct-access plane"
                assert_contains results.txt "preferredPlanes:" "$file did not render preferredPlanes"
                assert_contains results.txt "- name: preferred-plane-alpha" "$file did not render the first preferred plane as an object"
                assert_contains results.txt "- name: preferred-plane-beta" "$file did not render the second preferred plane as an object"
                assert_contains results.txt "priority: 25" "$file did not render the preferred-plane priority"
             fi
             if [[ "$base" == "ephemeralplanes" ]]; then
                assert_contains results.txt "ephemeral: true" "$file did not pass ephemeral through to the plane config"
                assert_contains results.txt "storageSize: 10Gi" "$file did not pass storageSize through to the plane config"
                assert_contains results.txt "mountPath: \"/var/lib/HPCCSystems/spill\"" "$file did not mount the ephemeral spill plane"
                assert_contains results.txt "name: spill-volume" "$file did not render the generic ephemeral volume"
                assert_contains results.txt "storageClassName: \"local-csi\"" "$file did not render the generic ephemeral storage class"
                assert_contains results.txt "storage: 20Gi" "$file did not render the generic ephemeral storage request"
                assert_not_contains results.txt "storage: 10Gi" "$file unexpectedly rendered the emptyDir metadata size as a storage request"
                assert_not_contains results.txt "name: .*spill.*-pvc" "$file generated a chart-owned PVC for a generic ephemeral plane"
                assert_volume_contains results.txt "temp-volume" "emptyDir: {}" "$file did not render the temp plane as emptyDir"
                assert_embedded_job_volume_contains results.txt "thormanager-job.yaml" "thor-csi-thormanager-job" "spill-volume" "/var/lib/HPCCSystems/spill" "local-csi" "20Gi" "$file did not render the CSI spill volume and mount in the Thor manager job"
                assert_embedded_job_volume_contains results.txt "thorworker-job.yaml" "thor-csi-thorworker-job" "spill-volume" "/var/lib/HPCCSystems/spill" "local-csi" "20Gi" "$file did not render the CSI spill volume and mount in the Thor worker job"
                assert_contains results.txt "The configuration contains ephemeral planes: \\[spill temp\\]" "$file did not warn about the explicit ephemeral planes"
                assert_contains results.txt "The configuration contains dynamically provisioned planes:" "$file did not describe dynamic storageClass planes"
                assert_not_contains results.txt "The configuration contains dynamically provisioned planes: \[dali" "$file incorrectly described the static dali plane as dynamically provisioned"
                assert_not_contains results.txt "sizeLimit" "$file unexpectedly generated an emptyDir sizeLimit"
                for size in null "" 0Gi -1Gi invalid
                do
                   if helm lint $hpccchart ${options} --values "$file" --set "storage.planes[5].storageSize=$size" > results.txt 2> errors.txt
                   then
                      echo "$file should have rejected generic ephemeral storageSize '$size'"
                      failed=1
                   else
                      assert_contains results.txt "storageSize" "$file failed without reporting the invalid storageSize '$size'"
                   fi
                done
             fi
      fi
   fi
done

echo Running invalid tests...
for file in $scriptdir/errtests/*.yaml
do
   helm lint $hpccchart ${options} --values $file > results.txt 2> errors.txt
   if [ $? -eq 0 ]
   then
      helm template $hpccchart ${options} --values $file > results.txt 2> errors.txt
      if [ $? -eq 0 ]
      then
         echo $file should have failed
         failed=1
      else
         echo "$file failed - correctly"
         cat errors.txt
      fi
   else
      echo "$file failed - correctly"
      cat results.txt
   fi
done

if type kubeval >/dev/null 2> /dev/null; then
   echo Running kubeval...
   helm template $hpccchart ${options} | kubeval --strict - >results.txt 2>errors.txt
   if [ $? -ne 0 ]
   then
      echo kubeval --strict failed
      cat errors.txt
      cat results.txt
      failed=1
   fi
fi

if type kube-score >/dev/null 2> /dev/null; then
   echo Running $(kube-score version)
   # Note we force all replicas to be > 1 as some checks are not done on replicas=1 cases e.g. antiaffinity
   helm template $hpccchart ${options} | sed "s/replicas: 1/replicas: 2/" | \
     kube-score score --output-format ci \
        --ignore-container-cpu-limit \
        --ignore-container-memory-limit \
        --ignore-test deployment-has-poddisruptionbudget \
        --ignore-test statefulset-has-poddisruptionbudget \
        --ignore-test container-ephemeral-storage-request-and-limit \
        --ignore-test statefulset-has-servicename \
        - >results.txt 2>errors.txt
   if [ $? -ne 0 ]
   then
      echo Running kube-score failed
      cat errors.txt
      cat results.txt
      failed=1
   fi
fi

exit $failed
