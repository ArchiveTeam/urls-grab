# encoding=utf8
import datetime
from distutils.version import StrictVersion
import functools
import hashlib
import io
import json
import os
import random
import re
import shutil
import socket
import ssl
import subprocess
import sys
import threading
import time
import shlex
import string
import sys
import zipfile

if sys.version_info[0] < 3:
    from urllib import unquote
    from urlparser import parse_qs
else:
    from urllib.parse import unquote, parse_qs

import lupa
import requests
import seesaw
from seesaw.config import realize, NumberConfigValue
from seesaw.externalprocess import WgetDownload
from seesaw.item import ItemInterpolation, ItemValue
from seesaw.pipeline import Pipeline
from seesaw.project import Project
from seesaw.task import SimpleTask, LimitConcurrent
from seesaw.tracker import GetItemFromTracker, PrepareStatsForTracker, \
    UploadWithTracker, SendDoneToTracker
from seesaw.util import find_executable
import zstandard
import validators

if StrictVersion(seesaw.__version__) < StrictVersion('0.8.5'):
    raise Exception('This pipeline needs seesaw version 0.8.5 or higher.')

LOCK = threading.Lock()


###########################################################################
# Find a useful Wget+Lua executable.
#
# WGET_AT will be set to the first path that
# 1. does not crash with --version, and
# 2. prints the required version string

class HigherVersion:
    def __init__(self, expression, min_version):
        self._expression = re.compile(expression)
        self._min_version = min_version

    def search(self, text):
        for result in self._expression.findall(text):
            if result >= self._min_version:
                print('Found version {}.'.format(result))
                return True

WGET_AT = find_executable(
    'Wget+AT',
    HigherVersion(
        r'(GNU Wget 1\.[0-9]{2}\.[0-9]{1}-at\.[0-9]{8}\.[0-9]{2})[^0-9a-zA-Z\.-_]',
        'GNU Wget 1.21.3-at.20261126.02'
    ),
    [
        './wget-at',
        '/home/warrior/data/wget-at-nss'
    ]
)

if not WGET_AT:
    raise Exception('No usable Wget+At found.')

WGET_AT_COMMAND = [WGET_AT]


###########################################################################
# The version number of this pipeline definition.
#
# Update this each time you make a non-cosmetic change.
# It will be added to the WARC files and reported to the tracker.
VERSION = '20261126.01'
#USER_AGENT = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/86.0.4240.183 Safari/537.36'
TRACKER_ID = 'urls'
TRACKER_HOST = 'legacy-api.arpa.li'
MULTI_ITEM_SIZE = 100
#MAX_DUPES_LIST_SIZE = 10000
DNS_SERVERS = ['9.9.9.10', '149.112.112.10' ,'2620:fe::10' ,'2620:fe::fe:10'] #Quad9
with open('static-filter-discovered.txt', 'r') as f:
    FILTER_PATTERNS = [l.strip() for l in f]
with open('static-reject-sites.txt', 'r') as f:
    REJECT_SITES = [l.strip() for l in f]
EXTRACT_OUTLINKS = {}

for filename, siteslist in [
    ('data/bloomfilter_accept.bin', 'static-extract-outlinks-domains.txt'),
    ('data/bloomfilter_reject.bin', 'static-reject-sites.txt')
]:
    if os.path.isfile(filename) \
        and os.path.getmtime(filename) <= os.path.getmtime(siteslist):
        os.remove(filename)

###########################################################################
# This section defines project-specific tasks.
#
# Simple tasks (tasks that do not need any concurrency) are based on the
# SimpleTask class and have a process(item) method that is called for
# each item.
class CheckIP(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'CheckIP')
        self._counter = 0

    def process(self, item):
        if self._counter <= 0:
            command = WGET_AT_COMMAND + [
                '-U', 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10.9; rv:63.0) Gecko/20100101 Firefox/63.0',
                '--host-lookups', 'dns',
                '--hosts-file', '/dev/null',
                '--resolvconf-file', 'resolv.conf',
                '--dns-servers', ','.join(DNS_SERVERS),
                '--output-document', '-',
                '--max-redirect', '0',
                '--save-headers',
                '--no-check-certificate',
                '--no-hsts'
            ]
            kwargs = {
                'timeout': 60,
                'capture_output': True
            }

            url = 'https://legacy-api.arpa.li/now'
            returned = subprocess.run(
                command+[url],
                **kwargs
            )
            assert returned.returncode == 0, 'Invalid return code {} on {}.'.format(returned.returncode, url)
            assert re.match(
                b'^HTTP/1\\.1 200 OK\r\n'
                b'Server: openresty\r\n'
                b'Date: [A-Z][a-z]{2}, [0-9]{2} [A-Z][a-z]{2} 202[0-9] [0-9]{2}:[0-9]{2}:[0-9]{2} GMT\r\n'
                b'Content-Type: text/plain\r\n'
                b'Connection: keep-alive\r\n'
                b'Content-Length: 1[0-9]\r\n'
                b'Cache-Control: no-store\r\n'
                b'\r\n'
                b'[0-9]{10}\\.[0-9]{1,3}$',
                returned.stdout
            ), 'Bad stdout on {}, got {}.'.format(url, repr(returned.stdout))

            actual_time = float(returned.stdout.rsplit(b'\n', 1)[1])
            local_time = time.time()
            max_diff = 180
            diff = abs(actual_time-local_time)
            assert diff < max_diff, 'Your time {} is more than {} seconds off of {}.'.format(local_time, max_diff, actual_time)

            for url in (
                'http://domain.invalid/',
                'http://example.test/',
                'http://www/',
                'http://example.test/example',
                'http://nxdomain.archiveteam.org/'
            ):
                returned = subprocess.run(
                    command+[url],
                    **kwargs
                )
                assert len(returned.stdout) == 0, 'Bad stdout on {}, got {}.'.format(url, repr(returned.stdout))
                assert (
                    b'failed: No IPv4/IPv6 addresses for host.\n'
                    + bytes(WGET_AT.split('/')[-1], 'utf8')
                    + b': unable to resolve host address'
                ) in returned.stderr, 'Bad stderr on {}, got {}.'.format(url, repr(returned.stderr))
                assert returned.returncode == 4, 'Invalid return code {} on {}.'.format(returned.returncode, url)

            url = 'https://on.quad9.net/'
            returned = subprocess.run(
                command+[url],
                **kwargs
            )
            assert returned.returncode == 0, 'Invalid return code {} on {}.'.format(returned.returncode, url)
            assert re.match(
                b'^HTTP/1\\.1 200 OK\r\n'
                b'Server: nginx/1\\.22\\.1\r\n'
                b'Date: [A-Z][a-z]{2}, [0-9]{2} [A-Z][a-z]{2} 202[0-9] [0-9]{2}:[0-9]{2}:[0-9]{2} GMT\r\n'
                b'Content-Type: text/html\r\n'
                b'Content-Length: [23][0-9]{3}\r\n'
                b'Last-Modified: [A-Z][a-z]{2}, [0-9]{2} [A-Z][a-z]{2} 202[0-9] [0-9]{2}:[0-9]{2}:[0-9]{2} GMT\r\n'
                b'Connection: keep-alive\r\n'
                b'Keep-Alive: timeout=5\r\n'
                b'ETag: "[^"]+"\r\n'
                b'Strict-Transport-Security: max-age=63072000; includeSubdomains; preload\r\n'
                b'Accept-Ranges: bytes\r\n'
                b'\r\n',
                returned.stdout
            ), 'Bad stdout on {}, got {}.'.format(url, repr(returned.stdout))
            for b in (
                b'<title>Yes, you ARE using quad9. | Quad9</title>',
                b'<h1 id="banner">YES</h1>',
                b'data-result="yes"'
            ):
                assert b in returned.stdout, 'Bad stdout on {}, got {}.'.format(url, repr(returned.stdout))

            #url = 'http://on.quad9.net/'
            #returned = subprocess.run(
            #    command+[url],
            #    **kwargs
            #)
            #assert len(returned.stdout) == 0, 'Bad stdout on {}, got {}.'.format(url, repr(returned.stdout))
            #assert returned.returncode == 8, 'Invalid return code {} on {}.'.format(returned.returncode, url)
            #assert (
            #    b'301 Moved Permanently\n'
            #    b'Location: https://on.quad9.net/ [following]\n'
            #    b'0 redirections exceeded.\n'
            #) in returned.stderr, 'Bad stderr on {}, got {}.'.format(url, repr(returned.stderr))

        # Check only occasionally
        if self._counter <= 0:
            self._counter = 30
        else:
            self._counter -= 1


class CheckRequirements(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'CheckRequirements')
        self._checked = False

    def process(self, item):
        if not self._checked:
            assert shutil.which('pdftohtml') is not None
            assert shutil.which('gzip') is not None
            self._checked = True


class UpdateCertificates(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'UpdateCertificates')
        self._last_update = 0

    def process(self, item):
        with LOCK:
            filename = os.path.join(item['data_dir'].rsplit('/', 1)[0], 'ca-certificates.crt')
            if time.time() - self._last_update >= 3600:
                data = b''
                with open('/etc/ssl/certs/ca-certificates.crt', 'rb') as f:
                    data += f.read() + b'\n'
                item.log_output('Added {} local CA certificate roots.'.format(data.count(b'-----BEGIN CERTIFICATE-----')))
                response = requests.get(
                   'https://ccadb.my.salesforce-sites.com/mozilla/IncludedRootsPEMTxt?TrustBitsInclude=Websites',
                    timeout=60
                )
                response.raise_for_status()
                data += response.content.rstrip() + b'\n'
                item.log_output('Added {} Mozilla CA certificate roots'.format(response.content.count(b'-----BEGIN CERTIFICATE-----')))
                response = requests.get(
                    'https://firefox-settings-attachments.cdn.mozilla.net/bundles/security-state--intermediates.zip',
                    timeout=60
                )
                response.raise_for_status()
                count = data.count(b'-----BEGIN CERTIFICATE-----')
                with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
                    for name in archive.namelist():
                        if not name.endswith('.meta.json'):
                            data += archive.read(name).rstrip() + b'\n'
                item.log_output('Added {} Mozilla intermediate CA certificates.'.format(data.count(b'-----BEGIN CERTIFICATE-----')-count))
                ssl.SSLContext().load_verify_locations(cadata=data.decode('ascii'))
                certificates = re.findall(b'-----BEGIN CERTIFICATE-----[^-]+-----END CERTIFICATE-----', data)
                data = b'\n'.join(set(certificates)) + b'\n'
                path = filename + '.tmp'
                with open(path, 'wb') as f:
                    f.write(data)
                os.replace(path, filename)
                item.log_output('Got a total {} CA certificates.'.format(data.count(b'-----BEGIN CERTIFICATE-----')))
                self._last_update = time.time()


class PrepareDirectories(SimpleTask):
    def __init__(self, warc_prefix):
        SimpleTask.__init__(self, 'PrepareDirectories')
        self.warc_prefix = warc_prefix

    def process(self, item):
        item_name = item['item_name']
        item_name_hash = hashlib.sha1(item_name.encode('utf8')).hexdigest()
        escaped_item_name = item_name_hash
        dirname = '/'.join((item['data_dir'], escaped_item_name))

        if os.path.isdir(dirname):
            shutil.rmtree(dirname)

        os.makedirs(dirname)

        item['item_dir'] = dirname
        item['warc_file_base'] = '-'.join([
            self.warc_prefix,
            item_name_hash,
            time.strftime('%Y%m%d-%H%M%S')
        ])

        #if not os.path.isfile('duplicate-urls.txt'):
        #    open('duplicate-urls.txt', 'w').close()

        open('%(item_dir)s/%(warc_file_base)s.warc.zst' % item, 'w').close()
        open('%(item_dir)s/%(warc_file_base)s_bad-urls.txt' % item, 'w').close()
        #open('%(item_dir)s/%(warc_file_base)s_duplicate-urls.txt' % item, 'w').close()


class MoveFiles(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'MoveFiles')

    def process(self, item):
        os.rename('%(item_dir)s/%(warc_file_base)s.warc.zst' % item,
            '%(data_dir)s/%(warc_file_base)s.%(dict_project)s.%(dict_id)s.warc.zst' % item)

        shutil.rmtree('%(item_dir)s' % item)


class SetBadUrls(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'SetBadUrls')

    def process(self, item):
        item['item_name_original'] = item['item_name']
        items = item['item_name'].split('\0')
        items_lower = [normalize_url(url) for url in item['item_urls']]
        with open('%(item_dir)s/%(warc_file_base)s_bad-urls.txt' % item, 'r') as f:
            for url in {
                normalize_url(url) for url in f
            }:
                index = items_lower.index(url)
                items.pop(index)
                items_lower.pop(index)
        item['item_name'] = '\0'.join([s for s in items if s not in item['skipped_items']])


class SetDuplicateUrls(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, 'SetNewDuplicates')

    def process(self, item):
        with LOCK:
            self._process(item)

    def _process(self, item):
        with open('duplicate-urls.txt', 'r') as f:
            duplicates = {s.strip() for s in f}
        with open('%(item_dir)s/%(warc_file_base)s_duplicate-urls.txt' % item, 'r') as f:
            for url in f:
                duplicates.add(url.strip())
        with open('duplicate-urls.txt', 'w') as f:
            # choose randomly, to cycle periodically popular URLs
            duplicates = list(duplicates)
            random.shuffle(duplicates)
            f.write('\n'.join(duplicates[:MAX_DUPES_LIST_SIZE]))


class MaybeSendDoneToTracker(SendDoneToTracker):
    def enqueue(self, item):
        if len(item['item_name']) == 0:
            return self.complete_item(item)
        return super(MaybeSendDoneToTracker, self).enqueue(item)


def get_hash(filename):
    with open(filename, 'rb') as in_file:
        return hashlib.sha1(in_file.read()).hexdigest()

CWD = os.getcwd()
PIPELINE_SHA1 = get_hash(os.path.join(CWD, 'pipeline.py'))
LUA_SHA1 = get_hash(os.path.join(CWD, 'urls.lua'))

def stats_id_function(item):
    d = {
        'pipeline_hash': PIPELINE_SHA1,
        'lua_hash': LUA_SHA1,
        'python_version': sys.version,
    }

    return d


class ZstdDict(object):
    created = 0
    data = None

    @classmethod
    def get_dict(cls, item):
        if cls.data is not None and time.time() - cls.created < 1800:
            return cls.data
        response = requests.get(
            'https://legacy-api.arpa.li/dictionary',
            params={
                'project': item['dict_project']
            }
        )
        response.raise_for_status()
        response = response.json()
        if cls.data is not None and response['id'] == cls.data['id']:
            cls.created = time.time()
            return cls.data
        print('Downloading latest dictionary.')
        response_dict = requests.get(response['url'])
        response_dict.raise_for_status()
        raw_data = response_dict.content
        if hashlib.sha256(raw_data).hexdigest() != response['sha256']:
            raise ValueError('Hash of downloaded dictionary does not match.')
        if raw_data[:4] == b'\x28\xB5\x2F\xFD':
            raw_data = zstandard.ZstdDecompressor().decompress(raw_data)
        cls.data = {
            'id': response['id'],
            'dict': raw_data
        }
        cls.created = time.time()
        return cls.data


def normalize_url(url):
    url = url.split('#')[0]
    while True:
        temp = unquote(url).strip().lower()
        if temp == url:
            break
        url = temp
    if url.count('/') < 3:
        url += '/'
    url = url.split('/', 3)
    if '@' in url[2]:
        url[2] = url[2].split('@')[-1]
    if ':' in url[2]:
        url[2] = url[2].split(':')[0]
    url = '/'.join(url)
    return url


class WgetArgs(object):
    def realize(self, item):
        item['dict_project'] = TRACKER_ID
        dict_data = ZstdDict.get_dict(item)
        with open(os.path.join(item['item_dir'], 'zstdict'), 'wb') as f:
            f.write(dict_data['dict'])
        item['dict_id'] = dict_data['id']

        command = ['timeout', str(int((item['item_name'].count('\0')+1)*100))] + WGET_AT_COMMAND
        print('Using global timeout', command[1])

        wget_args = command + [
            '-v',
            '--host-lookups', 'dns',
            '--hosts-file', '/dev/null',
            '--resolvconf-file', 'resolv.conf',
            '--dns-bootstrap-servers', '8.8.8.8,8.8.4.4,2001:4860:4860::8888,2001:4860:4860::8844',
            '--dns-servers', 'https://doughstack.archiveteam.org/dns-query',
            '--doh-header', 'Authorization: Bearer ' + item['sigs']['doh'],
            '--shuffle-dns',
            '--reject-reserved-subnets',
            '--content-on-error',
            '--lua-script', 'urls.lua',
            '-o', ItemInterpolation('%(item_dir)s/wget.log'),
            #'--no-check-certificate',
            '--ca-certificate', os.path.join(item['data_dir'].rsplit('/', 1)[0], 'ca-certificates.crt'),
            '--impersonate', 'firefox148-h1',
            '--output-document', ItemInterpolation('%(item_dir)s/wget.tmp'),
            '--truncate-output',
            '-e', 'robots=off',
            '--recursive', '--level=inf',
            '--no-parent',
            '--timeout', '10',
            '--tries', '2',
            '--span-hosts',
            '--page-requisites',
            '--no-links-ordering',
            '--waitretry', '0',
            '--warc-file', ItemInterpolation('%(item_dir)s/%(warc_file_base)s'),
            '--warc-header', 'operator: Archive Team',
            '--warc-header', 'x-wget-at-project-version: ' + VERSION,
            '--warc-header', 'x-wget-at-project-name: ' + TRACKER_ID,
            '--warc-header', 'x-wget-at-command: '+shlex.join(command),
            '--warc-dedup-url-agnostic',
            '--warc-compression-use-zstd',
            '--warc-zstd-dict-no-include',
            '--header', 'Accept-Encoding: identity',
            #'--warc-tempdir', ItemInterpolation('%(item_dir)s'),
            #'--header', 'Connection: keep-alive',
            #'--header', 'Accept-Language: en-US;q=0.9, en;q=0.8'
        ]

        wget_args.extend([
            '--warc-zstd-dict', ItemInterpolation('%(item_dir)s/zstdict'),
        ])
        item['item_name'] = '\0'.join([
            item_name for item_name in item['item_name'].split('\0')
            if (item_name.startswith('custom:') and '&url=' in item_name)
                or item_name.startswith('http://')
                or item_name.startswith('https://')
        ])

        item['item_name_newline'] = item['item_name'].replace('\0', '\n')
        item_urls = []
        skipped_items = []
        custom_items = {}

        wget_args_more = []

        for item_name in item['item_name'].split('\0'):
            wget_args_more.append([])
            wget_args_more[-1].extend(['--warc-header', 'x-wget-at-project-item-name: '+item_name])
            wget_args_more[-1].append('item-name://'+item_name)
            item_name_context = None
            if '\x1f' in item_name:
                item_name_url, item_name_context = item_name.rsplit('\x1f', 1)
            else:
                item_name_url = item_name
            custom_item_data = {}
            if item_name_url.startswith('custom:'):
                data = parse_qs(item_name_url.split(':', 1)[1])
                for k, v in data.items():
                    if len(v) == 1:
                        data[k] = v[0]
                url = data['url']
                custom_item_data.update(data)
            else:
                url = item_name_url
            if item_name_context is not None:
                custom_item_data['context'] = {k: v[0] for k, v in parse_qs(item_name_context).items()}
            if len(custom_item_data) > 0:
                custom_items[normalize_url(url)] = custom_item_data
            item_urls.append(url)
            if validators.url('/'.join(url.replace('_', '-').split('/', 3)[:3])):
                wget_args_more[-1].append(url)
            else:
                skipped_items.append(item_name)

        lua = lupa.LuaRuntime(unpack_returned_tuples=True)
        filtered = lua.eval("""
            function(urls, patterns, sites)
                local result = {}
                for i, url in ipairs(urls) do
                    local url_site = string.match(url, "^https?://([^/:]+)")
                    local match = false
                    if url_site then
                        url_site = string.lower(string.match(url_site, "^(.-)%.*$"))
                        for _, site in pairs(sites) do
                            if url_site == site
                              or string.sub(url_site, -string.len(site)-1) == "." .. site then
                                match = "site " .. site
                            end
                        end
                    end
                    if not match then
                        for _, pattern in ipairs(patterns) do
                            if string.match(url, pattern) then
                                match = "pattern " .. pattern
                                break
                            end
                        end
                    end
                    result[i] = match
                end
                return result
            end
        """)(
            lua.table_from([d[3] if len(d) == 4 else '' for d in wget_args_more]),
            lua.table_from(FILTER_PATTERNS),
            lua.table_from(REJECT_SITES)
        )
        total_added = 0
        for i, d in enumerate(wget_args_more):
            if len(d) == 4 and filtered[i+1]:
                print('Filtering {} by {}.'.format(d[3], filtered[i+1]))
                #skipped_items.append(d[2].split('/', 2)[2])
            else:
                if len(d) == 4:
                    total_added += 1
                wget_args.extend(d)

        item['item_urls'] = item_urls
        item['item_urls_wget'] = json.dumps(item_urls)
        item['skipped_items'] = skipped_items
        item['custom_items'] = json.dumps(custom_items)

        assert len(item_urls) == item['item_name'].count('\0') + 1

        if len(item['item_name']) == 0 or total_added == 0:
            return realize(['sleep', '0'], item)

        if 'bind_address' in globals():
            wget_args.extend([
                '--bind-address', globals()['bind_address'],
                '--bind-dns-address', globals()['bind_address']
            ])
            print('')
            print('*** Wget will bind address at {0} ***'.format(
                globals()['bind_address']))
            print('')

        return realize(wget_args, item)

###########################################################################
# Initialize the project.
#
# This will be shown in the warrior management panel. The logo should not
# be too big. The deadline is optional.
project = Project(
    title = 'URLs',
    project_html = '''
    <img class="project-logo" alt="logo" src="https://wiki.archiveteam.org/images/thumb/7/77/ArchiveTeamWarriorLogo.png/235px-ArchiveTeamWarriorLogo.png" height="50px"/>
    <h2>Archiving sets of discovered outlinks. &middot; <a href="https://tracker.archiveteam.org/urls/">Leaderboard</a></span></h2>
    '''
)

pipeline = Pipeline(
    CheckIP(),
    CheckRequirements(),
    UpdateCertificates(),
    GetItemFromTracker('https://{}/{}/multi={}/'
        .format(TRACKER_HOST, TRACKER_ID, MULTI_ITEM_SIZE),
        downloader, VERSION),
    PrepareDirectories(warc_prefix='urls'),
    WgetDownload(
        WgetArgs(),
        max_tries=1,
        accept_on_exit_code=[0, 4, 8],
        env={
            'item_dir': ItemValue('item_dir'),
            'item_name': ItemValue('item_name_newline'),
            'item_urls': ItemValue('item_urls_wget'),
            'custom_items': ItemValue('custom_items'),
            'warc_file_base': ItemValue('warc_file_base')
        }
    ),
    SetBadUrls(),
    #SetDuplicateUrls(),
    PrepareStatsForTracker(
        defaults={'downloader': downloader, 'version': VERSION},
        file_groups={
            'data': [
                ItemInterpolation('%(item_dir)s/%(warc_file_base)s.warc.zst')
            ]
        },
        id_function=stats_id_function,
    ),
    MoveFiles(),
    LimitConcurrent(NumberConfigValue(min=1, max=20, default='2',
        name='shared:rsync_threads', title='Rsync threads',
        description='The maximum number of concurrent uploads.'),
        UploadWithTracker(
            'https://%s/%s' % (TRACKER_HOST, TRACKER_ID),
            downloader=downloader,
            version=VERSION,
            files=[
                ItemInterpolation('%(data_dir)s/%(warc_file_base)s.%(dict_project)s.%(dict_id)s.warc.zst')
            ],
            rsync_target_source_path=ItemInterpolation('%(data_dir)s/'),
            rsync_extra_args=[
                '--recursive',
                '--min-size', '1',
                '--no-compress',
                '--compress-level', '0',
                #'--ipv6'
            ]
        ),
    ),
    MaybeSendDoneToTracker(
        tracker_url='https://%s/%s' % (TRACKER_HOST, TRACKER_ID),
        stats=ItemValue('stats')
    )
)
