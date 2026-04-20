## 작업 배경

OpenStack Cinder 백업의 증분 백업이 실제로는 풀스캔을 하는 문제를
해결하기 위해 CBT(Changed Block Tracking)를 도입하는 작업.

## 스펙
https://review.opendev.org/c/openstack/cinder-specs/+/985089

## 구현 범위 (Ceph RBD → RGW/Swift 조합 타겟)

### 변경 파일
- cinder/volume/drivers/rbd.py
  - RBDImageIOWrapper에 get_cbt_extents() 추가
  - create_cbt_snapshot(), delete_cbt_snapshot() 추가

- cinder/backup/chunkeddriver.py
  - backup()에 CBT 분기 추가 (기존 코드 무변경)
  - _backup_with_cbt() 신규 추가
  - _get_cbt_reference_point() 신규 추가
  - _save_cbt_metadata() 신규 추가

### 핵심 동작
1. 백업 완료 후 RBD 스냅샷 생성
2. 스냅샷 이름을 백업 메타데이터에 저장
3. 다음 증분 백업 시 메타데이터에서 스냅샷 이름 꺼내서
   diff_iterate() 기준점으로 사용
4. 변경분만 읽어서 RGW에 업로드
5. 이전 스냅샷 삭제, 새 스냅샷 생성

### fallback
- CBT 실패 시 기존 SHA256 풀스캔으로 자동 fallback
- parent_id 없으면 (최초 풀백업) 기존 로직 그대로
