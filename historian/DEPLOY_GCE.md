# Deploy Historian từ GitLab-hosted runner lên GCE

Pipeline trên nhánh `historian` chạy kiểm tra Compose trên GitLab. Job `deploy_historian` chạy thủ công, lấy quyền Google Cloud qua Workload Identity Federation và gửi bản phát hành tới VM qua SSH/IAP. TimescaleDB giữ dữ liệu tại `/srv/trade-bot-data/db`. VM cần Docker và SSH.

## 1. Gỡ Runner trên VM

Nếu terminal đang hỏi URL hoặc token, nhấn Ctrl+C. Nếu đã nhấn Ctrl+Z, chạy `jobs`, dùng `fg %N` với đúng số job, rồi Ctrl+C. Làm tương tự với job verify nếu còn treo. Xóa runner đã tạo trong GitLab để thu hồi token đã lộ, nếu runner đó vẫn còn.

Trên SSH của VM:

```bash
sudo systemctl disable --now gitlab-runner
sudo gpasswd -d gitlab-runner docker
sudo apt-get purge -y gitlab-runner gitlab-runner-helper-images
docker_root=$(sudo docker info --format '{{.DockerRootDir}}')
df -h "$docker_root"
```

Nếu `gpasswd` báo user chưa thuộc nhóm thì tiếp tục lệnh purge. Có thể bỏ cấu hình APT của GitLab Runner sau khi xác nhận đúng file:

```bash
sudo grep -lF 'packages.gitlab.com/runner/gitlab-runner' \
  /etc/apt/sources.list.d/* 2>/dev/null
# Chỉ chạy nếu kết quả bên trên đúng là file này:
sudo rm -f /etc/apt/sources.list.d/runner_gitlab-runner.list
```

Các lệnh trên chỉ gỡ Runner. Giữ Docker và mount dữ liệu để triển khai.

## 2. Chuẩn bị đĩa và env trên VM

Kiểm tra `lsblk -f` và `findmnt -M /srv/trade-bot-data`. Khi kiểm tra lần trước, `/dev/sdb` là đĩa phụ 150 GB và chưa thấy filesystem signature. Nếu vẫn là đĩa mới, tạo filesystem một lần với `sudo mkfs.ext4 -m 0 /dev/sdb`. Chỉ format sau khi xác nhận đúng đĩa trống. Nếu đã có dữ liệu, mount filesystem hiện có.

```bash
sudo install -d /srv/trade-bot-data
sudo blkid /dev/sdb
```

Dùng `sudoedit /etc/fstab` và thêm dòng sau nếu mount chưa được khai báo. Thay `UUID_CUA_DISK` bằng UUID thực:

```text
UUID=UUID_CUA_DISK /srv/trade-bot-data ext4 defaults,nofail 0 2
```

Sau đó chạy:

```bash
mountpoint -q /srv/trade-bot-data || sudo mount /srv/trade-bot-data
df -h /srv/trade-bot-data
```

Tạo file env nếu chưa có. Cấu hình này dùng mốc backfill từ 2020 như file mẫu hiện tại.

```bash
sudo bash <<'BASH'
set -e
install -d -m 0750 -o root -g root /srv/trade-bot
env_file=/srv/trade-bot/historian.env
umask 077
if [ ! -e "$env_file" ]; then
  cat > "$env_file" <<EOF
POSTGRES_PASSWORD=$(openssl rand -hex 32)
HISTORIAN_API_KEY=$(openssl rand -hex 32)
AI_PROJECT_DATA_ROOT=/srv/trade-bot-data
HISTORIAN_TRAINING_START=2020-01-01T00:00:00Z
HISTORIAN_API_PORT=8000
EOF
fi
chown root:root "$env_file"
chmod 0600 "$env_file"
BASH
```

Lấy **public host key** để GitLab kiểm tra đúng VM khi SSH. Chỉ copy hai trường được in ra.

```bash
sudo awk '{print $1, $2}' /etc/ssh/ssh_host_ed25519_key.pub
```

## 3. Cấu hình GitLab và quyền Google Cloud

Trong GitLab, bật **Instance runners** dưới **Settings → CI/CD → Runners** và bảo vệ nhánh `historian` dưới **Settings → Repository → Branch rules**. Giới hạn quyền push nhánh cho người được phép deploy.

Mở [GitLab Project API](https://gitlab.com/api/v4/projects/PhamPhuck5%2Ftrade-bot) trong phiên có quyền đọc project. Lấy `id` và `namespace.id`. Nếu API cần xác thực, dùng GitLab API với token có quyền `read_api` từ máy của m. Hai ID là số, dùng để ràng buộc OIDC theo đúng project và namespace.

Trong **Google Cloud Shell**, chạy đoạn dưới bằng tài khoản có quyền quản lý IAM và VM. Điền hai ID GitLab trước khi chạy.

```bash
set -e
PROJECT=project-f56a2a3e-5114-45f7-b42
ZONE=asia-southeast1-c
VM=instance-20261203-141617
GITLAB_PROJECT_ID=DIEN_PROJECT_ID
GITLAB_NAMESPACE_ID=DIEN_NAMESPACE_ID
[[ "$GITLAB_PROJECT_ID" =~ ^[0-9]+$ && "$GITLAB_NAMESPACE_ID" =~ ^[0-9]+$ ]]

POOL=gitlab-historian
PROVIDER=gitlab-com
SA_NAME=historian-gitlab-deploy
SA="$SA_NAME@$PROJECT.iam.gserviceaccount.com"

gcloud services enable compute.googleapis.com iap.googleapis.com oslogin.googleapis.com \
  iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com --project="$PROJECT"

PROJECT_NUMBER=$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')
gcloud iam service-accounts create "$SA_NAME" --project="$PROJECT"

gcloud iam workload-identity-pools create "$POOL" \
  --project="$PROJECT" --location=global --display-name='GitLab Historian'

gcloud iam workload-identity-pools providers create-oidc "$PROVIDER" \
  --project="$PROJECT" --location=global --workload-identity-pool="$POOL" \
  --issuer-uri=https://gitlab.com --allowed-audiences=https://gitlab.com \
  --attribute-mapping='google.subject=assertion.sub,attribute.project_id=assertion.project_id,attribute.namespace_id=assertion.namespace_id,attribute.ref=assertion.ref,attribute.ref_type=assertion.ref_type,attribute.ref_protected=assertion.ref_protected' \
  --attribute-condition="attribute.project_id == '$GITLAB_PROJECT_ID' && attribute.namespace_id == '$GITLAB_NAMESPACE_ID' && attribute.ref_type == 'branch' && attribute.ref == 'historian' && attribute.ref_protected == 'true'"

POOL_RESOURCE="projects/$PROJECT_NUMBER/locations/global/workloadIdentityPools/$POOL"
gcloud iam service-accounts add-iam-policy-binding "$SA" --project="$PROJECT" \
  --role=roles/iam.workloadIdentityUser \
  --member="principalSet://iam.googleapis.com/$POOL_RESOURCE/attribute.project_id/$GITLAB_PROJECT_ID"

gcloud compute instances add-iam-policy-binding "$VM" --project="$PROJECT" --zone="$ZONE" \
  --member="serviceAccount:$SA" --role=roles/compute.osAdminLogin

gcloud iam roles create historianSshLookup --project="$PROJECT" \
  --title='Historian gcloud SSH lookup' \
  --permissions=compute.projects.get,compute.instances.list

gcloud projects add-iam-policy-binding "$PROJECT" \
  --member="serviceAccount:$SA" --role="projects/$PROJECT/roles/historianSshLookup" \
  --condition=None

VM_INTERNAL_IP=$(gcloud compute instances describe "$VM" --project="$PROJECT" --zone="$ZONE" \
  --format='value(networkInterfaces[0].networkIP)')
test -n "$VM_INTERNAL_IP"
gcloud projects add-iam-policy-binding "$PROJECT" \
  --member="serviceAccount:$SA" --role=roles/iap.tunnelResourceAccessor \
  --condition="expression=destination.ip == '$VM_INTERNAL_IP' && destination.port == 22,title=historian-vm-ssh"

VM_SA=$(gcloud compute instances describe "$VM" --project="$PROJECT" --zone="$ZONE" \
  --format='value(serviceAccounts[0].email)')
if [ -n "$VM_SA" ]; then
  gcloud iam service-accounts add-iam-policy-binding "$VM_SA" --project="$PROJECT" \
    --member="serviceAccount:$SA" --role=roles/iam.serviceAccountUser
fi

printf 'GCP_WIF_PROVIDER=%s/providers/%s\nGCP_DEPLOY_SERVICE_ACCOUNT=%s\n' \
  "$POOL_RESOURCE" "$PROVIDER" "$SA"
```

VM cần **OS Login** và firewall cho IAP TCP đến cổng 22. Bật OS Login trên đúng VM. Google Cloud chuyển từ metadata SSH keys sang OS Login, nên giữ phiên SSH hiện tại và thử mở phiên mới bằng tài khoản GCP của m ngay sau khi bật.

```bash
gcloud compute instances add-metadata "$VM" --project="$PROJECT" --zone="$ZONE" \
  --metadata=enable-oslogin=TRUE
```

Nếu VPC chưa có rule phù hợp cho IAP SSH, tạo rule giới hạn theo tag trên VM đích:

```bash
VM_NETWORK=$(gcloud compute instances describe "$VM" --project="$PROJECT" --zone="$ZONE" \
  --format='value(networkInterfaces[0].network.basename())')
gcloud compute instances add-tags "$VM" --project="$PROJECT" --zone="$ZONE" \
  --tags=historian-iap-ssh
gcloud compute firewall-rules create historian-allow-iap-ssh --project="$PROJECT" \
  --network="$VM_NETWORK" --direction=INGRESS --allow=tcp:22 \
  --source-ranges=35.235.240.0/20 --target-tags=historian-iap-ssh
```

Tạo các biến kiểu **Variable** trong **GitLab → Settings → CI/CD → Variables**. Đánh dấu **Protected** cho các biến deploy.

| Biến | Giá trị |
| --- | --- |
| `GCP_PROJECT_ID` | `project-f56a2a3e-5114-45f7-b42` |
| `GCE_ZONE` | `asia-southeast1-c` |
| `GCE_INSTANCE` | `instance-20261203-141617` |
| `GCP_WIF_PROVIDER` | Giá trị Cloud Shell in ra |
| `GCP_DEPLOY_SERVICE_ACCOUNT` | Giá trị Cloud Shell in ra |
| `GCE_SSH_HOST_PUBLIC_KEY` | Hai trường public host key lấy trực tiếp từ VM |

Tài liệu tham chiếu [Workload Identity Federation cho GitLab](https://docs.cloud.google.com/iam/docs/workload-identity-federation-with-deployment-pipelines), [OS Login](https://docs.cloud.google.com/compute/docs/oslogin/set-up-oslogin) và [IAP TCP forwarding](https://docs.cloud.google.com/iap/docs/using-tcp-forwarding).

## 4. Push và deploy

Từ checkout nhánh `historian` trên Windows:

```powershell
git add -- .gitlab-ci.yml .gitlab/deploy-via-iap.sh .gitlab/deploy-on-vm.sh historian/DEPLOY_GCE.md
git commit -m "Deploy Historian through GitLab-hosted runners"
git push gitlab historian
```

Trên GitLab, đợi `validate_historian` xanh rồi bấm **Play** ở `deploy_historian`. Kiểm tra trên VM:

```bash
sudo docker ps --filter label=com.docker.compose.project=historian-training
curl -fsS http://127.0.0.1:8000/health/live
curl -fsS http://127.0.0.1:8000/health/data
```

Job xanh xác nhận container đã lên. Tiến độ archive backfill xem qua `/health/data` và log của Historian.
