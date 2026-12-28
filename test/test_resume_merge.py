"""续传与合并：用内存中的 OBS 走完整流程，检查最终对象内容。"""
import os
import sys
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../src')))

from pyobs.core import StreamUploader

BODY = bytes(range(100))


class FakeObs:
    """只实现分段上传。合并时按请求中的分段拼接，与 OBS 行为一致。"""

    def __init__(self):
        self.objects, self.uploads = {}, {}
        self.fail_list_after = None

    @staticmethod
    def _ok(**body):
        return SimpleNamespace(status=200, body=SimpleNamespace(**body))

    def seed(self, key, parts):
        self.uploads[f"uid-{key}"] = (key, dict(parts))

    def listMultipartUploads(self, bucket, multipart):
        return self._ok(upload=[SimpleNamespace(key=k, uploadId=u) for u, (k, _) in self.uploads.items()])

    def initiateMultipartUpload(self, bucket, key):
        self.seed(key, {})
        return self._ok(uploadId=f"uid-{key}")

    def listParts(self, bucket, key, uid, partNumberMarker=None):
        """每页两个分段。"""
        if self.fail_list_after is not None:
            if self.fail_list_after == 0:
                return SimpleNamespace(status=500, errorMessage="busy")
            self.fail_list_after -= 1
        parts = [(n, d) for n, d in sorted(self.uploads[uid][1].items()) if n > (partNumberMarker or 0)]
        page = parts[:2]
        return self._ok(
            parts=[SimpleNamespace(partNumber=n, size=len(d), etag=d.hex()) for n, d in page],
            isTruncated=len(parts) > 2,
            nextPartNumberMarker=page[-1][0] if page else None,
        )

    def uploadPart(self, bucketName, objectKey, partNumber, uploadId, content, partSize):
        self.uploads[uploadId][1][partNumber] = content
        return self._ok(etag=content.hex())

    def abortMultipartUpload(self, bucket, key, uid):
        self.uploads.pop(uid, None)
        return self._ok()

    def completeMultipartUpload(self, bucket, key, uid, request):
        parts = self.uploads[uid][1]
        for p in request.parts:
            if parts.get(p.partNum, b"").hex() != p.etag:
                return SimpleNamespace(status=400, errorCode="InvalidPart", errorMessage="etag")
        self.objects[key] = b"".join(parts[p.partNum] for p in request.parts)
        del self.uploads[uid]
        return self._ok()


class ResumeMergeCase(unittest.TestCase):
    def setUp(self):
        self.obs = FakeObs()
        with patch('pyobs.core.ObsClient', return_value=self.obs):
            self.uploader = StreamUploader(ak="t", sk="t", server="t", bucket_name="t", part_size=10)

    def _resume(self, part_size, body=BODY, **kwargs):
        self.uploader.part_size = part_size
        context = self.uploader.init_upload("k")
        size = self.uploader.upload_stream(
            context, iter([body[context.offset:]]), total_size=len(body), **kwargs)
        return context, size

    def _seed(self, *numbers):
        self.obs.seed("k", {n: BODY[(n - 1) * 10:n * 10] for n in numbers})

    def test_stale_parts_after_gap_are_not_merged(self):
        """缺第 3 段，续传时分段变大：旧的 4、5 段不能拼到末尾。"""
        self._seed(1, 2, 4, 5)
        context, size = self._resume(part_size=80)
        self.assertEqual((context.offset, size), (20, 100))
        self.assertEqual(self.obs.objects["k"], BODY)

    def test_resume_with_any_part_size(self):
        for part_size in (7, 10, 13, 25, 80, 200):
            with self.subTest(part_size=part_size):
                self._seed(1, 2, 4, 5)
                self._resume(part_size)
                self.assertEqual(self.obs.objects.pop("k"), BODY)

    def test_only_merge_is_left(self):
        self._seed(*range(1, 11))
        _, size = self._resume(part_size=10)
        self.assertEqual((size, self.obs.objects["k"]), (100, BODY))

    def test_empty_stream_does_not_merge_stale_parts(self):
        """没有可续传的连续分段且数据流为空时，不能拿残留分段拼出文件。"""
        self._seed(4, 5)
        self._resume(part_size=10, body=b"")
        self.assertEqual((self.obs.objects, self.obs.uploads), ({}, {}))

    def test_incomplete_part_listing_is_not_merged(self):
        """合并前的分段列表没查全：报错并保留任务，不能产生缺数据的文件。"""
        # 缺中间几段；以及全部传完只差合并时，缺末尾几段
        for count, pages in ((5, 3), (10, 5)):
            with self.subTest(count=count):
                self._seed(*range(1, count + 1))
                self.obs.fail_list_after = pages + 1  # init_upload 查完后，合并列表只查到第 1 页
                with self.assertRaisesRegex(Exception, "没有查全"):
                    self._resume(part_size=10)
                self.assertEqual(self.obs.objects, {})
                self.assertEqual(len(self.obs.uploads), 1)
                self.obs.fail_list_after = None
                self._resume(part_size=10)
                self.assertEqual(self.obs.objects.pop("k"), BODY)

    def test_before_complete_can_refuse_merge(self):
        def refuse():
            self.assertEqual(len(self.obs.uploads["uid-k"][1]), 10)  # 此时分段已全部传完
            raise RuntimeError("已被接管")

        with self.assertRaisesRegex(RuntimeError, "已被接管"):
            self._resume(part_size=10, before_complete=refuse)
        self.assertEqual(self.obs.objects, {})
        self.assertEqual(len(self.obs.uploads), 1)

    def test_shared_uploader_does_not_mix_parts(self):
        """两个文件同时传完、一起进入合并，各自只能用自己的分段。"""
        barrier, errors = threading.Barrier(2), []
        bodies = {"a": b"a" * 35, "b": b"b" * 52}

        def upload(key):
            try:
                context = self.uploader.init_upload(key)
                self.uploader.upload_stream(context, iter([bodies[key]]), total_size=len(bodies[key]),
                                            before_complete=lambda: barrier.wait(timeout=10))
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=upload, args=(key,)) for key in bodies]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual((errors, self.obs.objects), ([], bodies))


if __name__ == '__main__':
    unittest.main()
