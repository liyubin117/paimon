// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

/**
 * Client half of the @apache/dsh-paimon bundle.
 *
 * Two surfaces over the same Host routes:
 *  1. a sidebar panel (`sidebar.panellist` icon + `main` page) that reads the whole
 *     Apache Paimon documentation live from the official site (paimon.apache.org) through the
 *     Host's `paimon/docs` catalog and page routes;
 *  2. a Settings section (`settings.section`, id `paimon`) that inspects and manages the
 *     local pypaimon environment (python, venv, installed version).
 *
 * Everything here runs in the browser as a plain dynamic client module: React
 * is the single dependency (reached through the loader's factory argument),
 * there is no JSX and there are no other packages, and both surfaces talk to
 * the Host through the relative routes listed in `ROUTES` below (CONTRACT.md
 * section 4). All fetch calls are relative to the Harness origin.
 */
window.__ModuleLoader__.load({
  id: '@apache/dsh-paimon',
  factory(require) {
    const React = require('react');
    const h = React.createElement;

    /** Dictionary namespace owned by this plugin. */
    const NS = 'paimon';

    /** Host routes, relative to the Harness origin (no leading slash). */
    const ROUTES = {
      status: 'paimon/status',
      versions: 'paimon/versions',
      install: 'paimon/install',
      uninstall: 'paimon/uninstall',
      settings: 'paimon/settings',
      docsIndex: 'paimon/docs',
      docsRead: 'paimon/docs/',
    };

    /** Install polling cadence while a job is running. */
    const POLL_MS = 1500;
    /** Log lines shown in the install tail box. */
    const LOG_TAIL = 12;
    /** Maximum number of flattened search hits rendered in the rail. */
    const SEARCH_LIMIT = 40;

    /** Stable section order used by the docs rail. */
    const SECTION_ORDER = ['start', 'read', 'write', 'tables', 'advanced', 'multimodal', 'cli', 'reference'];

    /** English copy; every visible string on the page resolves through this. */
    const EN = {
      nav: 'Paimon Lake',
      title: 'Apache Paimon',
      intro: 'Manage the local pypaimon runtime that the Paimon table tools use.',
      'settings.docsMoved':
        'The Apache Paimon documentation lives in the sidebar now: open the Paimon Lake panel to read it live from paimon.apache.org.',

      'crash.title': 'This page hit a rendering error',
      'crash.body': 'The rest of Settings keeps working. Retry to rebuild the Paimon page.',

      'env.title': 'pypaimon environment',
      'env.subtitle': 'The local Python environment behind the Paimon table tools.',
      'env.refresh': 'Refresh',
      'env.refreshVersions': 'Refresh versions',
      'env.retry': 'Retry',
      'env.loading': 'Loading environment status…',
      'env.loadFailed': 'Could not read the environment status.',
      'env.python': 'Python',
      'env.pythonMissing': 'Not found',
      'env.source.config': 'from settings',
      'env.source.path': 'from PATH',
      'env.source.fallback': 'fallback',
      'env.venv': 'Virtual environment',
      'env.venvMissing': 'not created yet',
      'env.pypaimon': 'pypaimon',
      'env.notInstalled': 'Not installed',
      'env.ready': 'Ready',
      'env.notReady': 'Not ready',
      'env.chooseVersion': 'Choose a pypaimon version',
      'env.noVersions': 'No versions available. Refresh to query PyPI.',
      'env.install': 'Install',
      'env.installing': 'Installing…',
      'env.uninstall': 'Uninstall',
      'env.uninstalling': 'Uninstalling…',
      'env.confirmUninstall': 'Confirm uninstall',
      'env.confirmHint': 'Remove pypaimon from the local virtual environment?',
      'env.cancel': 'Cancel',
      'env.latestTag': 'latest',
      'env.installedTag': 'installed',
      'env.staleVersions': 'PyPI is unreachable; showing the cached version list.',
      'env.logTitle': 'Install log',
      'env.logEmpty': 'Waiting for output…',
      'env.jobRunning': 'Installing pypaimon {version}…',
      'env.jobRunningUnknown': 'Installing pypaimon…',
      'env.jobSucceeded': 'pypaimon {version} installed.',
      'env.jobSucceededUnknown': 'pypaimon installed.',
      'env.jobFailed': 'Installation failed.',
      'env.actionFailed': 'The request failed.',
      'env.calloutTitle': 'Table tools need pypaimon',
      'env.calloutBody': 'The paimon tool runs table operations through pypaimon inside a local virtual environment. It is not installed yet — choose a version and install it to enable reads, writes, and catalog management.',
      'env.configDataDir': 'Data directory',
      'env.configWarehouse': 'Default warehouse',
      'env.configDatabase': 'Default database',
      'env.configMaxRows': 'Max rows per read',
      'env.configUnset': 'not set',

      'warehouse.title': 'Warehouse',
      'warehouse.subtitle': 'Every Paimon tool call reads and writes here. The warehouse is pinned.',
      'warehouse.label': 'Default warehouse path',
      'warehouse.placeholder': '/path/to/warehouse',
      'warehouse.effective': 'Effective path',
      'warehouse.loading': 'Loading warehouse settings…',
      'warehouse.loadFailed': 'Could not read the warehouse settings.',
      'warehouse.retry': 'Retry',
      'warehouse.save': 'Save',
      'warehouse.saving': 'Saving…',
      'warehouse.clear': 'Clear',
      'warehouse.sourceSettings': 'from settings',
      'warehouse.sourceConfig': 'from plugin config',
      'warehouse.unset': 'Not set',
      'warehouse.saved': 'Saved. Every tool call reads and writes this path now.',
      'warehouse.hint': 'Pinned: every Paimon tool call uses this path; a per-call warehouse argument is ignored.',

      'docs.title': 'Apache Paimon documentation',
      'docs.subtitle': 'Live from paimon.apache.org, the official Apache Paimon documentation.',
      'docs.searchPlaceholder': 'Filter by title, group, section, or description',
      'docs.searchLabel': 'Search documentation',
      'docs.clearSearch': 'Clear search',
      'docs.noResults': 'No documents match this search.',
      'docs.empty': 'The official documentation catalog is empty. Refresh to read it from paimon.apache.org.',
      'docs.loadingIndex': 'Reading the official documentation from paimon.apache.org…',
      'docs.loadingIndexHint': 'The first catalog build crawls the official site, so a cold load can take a few seconds.',
      'docs.loadFailedIndex': 'Could not read the documentation catalog from paimon.apache.org. Check the network and retry.',
      'docs.loadingDoc': 'Loading document…',
      'docs.loadFailedDoc': 'Could not read this page from paimon.apache.org. Check the network and retry.',
      'docs.retry': 'Retry',
      'docs.refresh': 'Refresh',
      'docs.copy': 'Copy',
      'docs.copied': 'Copied',
      'docs.copyFailed': 'Copy failed',
      'docs.count': '{count} docs',
      'docs.pick': 'Choose a document on the left to start reading.',
      'docs.updated': 'Updated {date}',
      'docs.stale': 'Cached copy',
      'docs.staleHint': 'The official site was unreachable, so this catalog is the cached copy.',
      'docs.live': 'Live',
      'docs.liveTitle': 'Live catalog from {source}',
      'docs.versionTitle': 'Documentation version {version}',

      'tools.title': 'Agent tools',
      'tools.intro': 'This page configures the runtime behind three model-facing tools:',
      'tools.paimonName': 'paimon',
      'tools.paimonDesc': 'Catalog and table operations: create, read (rows), aggregate (counts, sums, averages, group-by), write, delete, truncate, and inspect snapshots.',
      'tools.runtimeName': 'pypaimon_runtime',
      'tools.runtimeDesc': 'Check the environment, list available pypaimon versions, install or uninstall one.',
      'tools.docsName': 'paimon_docs',
      'tools.docsDesc': 'List and read the whole Apache Paimon documentation shown in the sidebar.',
      'tools.hint': 'Ask the agent to use these tools; the install status above decides whether table operations can run.',

      'section.start': 'Getting started',
      'section.read': 'Reading data',
      'section.write': 'Writing data',
      'section.tables': 'Tables & metadata',
      'section.advanced': 'Advanced',
      'section.multimodal': 'Multimodal',
      'section.cli': 'Command line',
      'section.reference': 'Reference',
    };

    /** Simplified Chinese copy; key set is identical to EN. */
    const ZH = {
      nav: 'Paimon 数据湖',
      title: 'Apache Paimon',
      intro: '管理 Paimon 表工具使用的本地 pypaimon 运行环境。',
      'settings.docsMoved': 'Apache Paimon 文档已移到左侧边栏：点开「Paimon 数据湖」面板即可阅读 paimon.apache.org 的官方文档。',

      'crash.title': '此页面渲染出错',
      'crash.body': '设置页的其余部分不受影响。重试可重新渲染 Paimon 页面。',

      'env.title': 'pypaimon 运行环境',
      'env.subtitle': 'Paimon 表工具依赖的本地 Python 环境。',
      'env.refresh': '刷新',
      'env.refreshVersions': '刷新版本',
      'env.retry': '重试',
      'env.loading': '正在读取环境状态…',
      'env.loadFailed': '无法读取环境状态。',
      'env.python': 'Python',
      'env.pythonMissing': '未找到',
      'env.source.config': '来自设置',
      'env.source.path': '来自 PATH',
      'env.source.fallback': '备用路径',
      'env.venv': '虚拟环境',
      'env.venvMissing': '尚未创建',
      'env.pypaimon': 'pypaimon',
      'env.notInstalled': '未安装',
      'env.ready': '已就绪',
      'env.notReady': '未就绪',
      'env.chooseVersion': '选择 pypaimon 版本',
      'env.noVersions': '暂无可用版本，请刷新以查询 PyPI。',
      'env.install': '安装',
      'env.installing': '安装中…',
      'env.uninstall': '卸载',
      'env.uninstalling': '卸载中…',
      'env.confirmUninstall': '确认卸载',
      'env.confirmHint': '从本地虚拟环境中移除 pypaimon？',
      'env.cancel': '取消',
      'env.latestTag': '最新',
      'env.installedTag': '已安装',
      'env.staleVersions': '无法访问 PyPI，当前显示缓存的版本列表。',
      'env.logTitle': '安装日志',
      'env.logEmpty': '等待输出…',
      'env.jobRunning': '正在安装 pypaimon {version}…',
      'env.jobRunningUnknown': '正在安装 pypaimon…',
      'env.jobSucceeded': 'pypaimon {version} 已安装。',
      'env.jobSucceededUnknown': 'pypaimon 已安装。',
      'env.jobFailed': '安装失败。',
      'env.actionFailed': '请求失败。',
      'env.calloutTitle': '表工具需要 pypaimon',
      'env.calloutBody': 'paimon 工具通过本地虚拟环境中的 pypaimon 执行表操作。当前尚未安装，选择一个版本并安装后即可读写表、管理 catalog。',
      'env.configDataDir': '数据目录',
      'env.configWarehouse': '默认 warehouse',
      'env.configDatabase': '默认数据库',
      'env.configMaxRows': '单次读取上限',
      'env.configUnset': '未设置',

      'warehouse.title': '默认 Warehouse',
      'warehouse.subtitle': 'Paimon 工具的所有读写都落在该仓库（已固定）。',
      'warehouse.label': '默认 Warehouse 路径',
      'warehouse.placeholder': '/path/to/warehouse',
      'warehouse.effective': '当前生效路径',
      'warehouse.loading': '正在加载 Warehouse 设置…',
      'warehouse.loadFailed': '无法读取 Warehouse 设置。',
      'warehouse.retry': '重试',
      'warehouse.save': '保存',
      'warehouse.saving': '保存中…',
      'warehouse.clear': '清除',
      'warehouse.sourceSettings': '来自设置',
      'warehouse.sourceConfig': '来自插件配置',
      'warehouse.unset': '未设置',
      'warehouse.saved': '已保存，所有工具调用都会读写该路径',
      'warehouse.hint': '已固定：所有 Paimon 工具调用都使用该路径，单次传入的 warehouse 会被忽略。',

      'docs.title': 'Apache Paimon 文档',
      'docs.subtitle': '来自 paimon.apache.org 的 Apache Paimon 官方文档。',
      'docs.searchPlaceholder': '搜索标题、分组、章节或描述',
      'docs.searchLabel': '搜索文档',
      'docs.clearSearch': '清除搜索',
      'docs.noResults': '没有匹配的文档。',
      'docs.empty': '官方文档目录为空，请刷新以从 paimon.apache.org 重新读取。',
      'docs.loadingIndex': '正在从 paimon.apache.org 读取官方文档…',
      'docs.loadingIndexHint': '首次构建目录需要抓取官网，冷启动可能需要几秒钟。',
      'docs.loadFailedIndex': '无法从 paimon.apache.org 读取文档目录，请检查网络后重试。',
      'docs.loadingDoc': '正在加载文档…',
      'docs.loadFailedDoc': '无法从 paimon.apache.org 读取该文档，请检查网络后重试。',
      'docs.retry': '重试',
      'docs.refresh': '刷新',
      'docs.copy': '复制',
      'docs.copied': '已复制',
      'docs.copyFailed': '复制失败',
      'docs.count': '{count} 篇',
      'docs.pick': '从左侧选择一篇文档开始阅读。',
      'docs.updated': '更新于 {date}',
      'docs.stale': '缓存副本',
      'docs.staleHint': '无法访问官网，当前显示的是缓存的文档目录。',
      'docs.live': '实时',
      'docs.liveTitle': '来自 {source} 的实时目录',
      'docs.versionTitle': '文档版本 {version}',

      'tools.title': 'Agent 工具',
      'tools.intro': '本页配置下面三个模型工具的运行时：',
      'tools.paimonName': 'paimon',
      'tools.paimonDesc': 'catalog 与表操作：创建、读取、聚合统计（计数/求和/均值/分组）、写入、删除、清空以及查看快照。',
      'tools.runtimeName': 'pypaimon_runtime',
      'tools.runtimeDesc': '检查环境、列出可用 pypaimon 版本、安装或卸载。',
      'tools.docsName': 'paimon_docs',
      'tools.docsDesc': '列出并阅读侧边栏展示的完整 Apache Paimon 文档。',
      'tools.hint': '让 agent 调用这些工具即可；表操作能否执行取决于上方的安装状态。',

      'section.start': '快速开始',
      'section.read': '读取数据',
      'section.write': '写入数据',
      'section.tables': '表与元数据',
      'section.advanced': '进阶',
      'section.multimodal': '多模态',
      'section.cli': '命令行',
      'section.reference': '参考',
    };

    /** All styles, rendered by the page's own <style> element. Tokens only. */
    const CSS = `
.pp-page {
  box-sizing: border-box;
  display: flex;
  flex-direction: column;
  gap: 14px;
  height: 100%;
  min-height: 0;
  padding: 4px 0 8px;
  color: var(--dsw-alias-label-primary);
  font: inherit;
}
.pp-sr-only {
  position: absolute;
  width: 1px;
  height: 1px;
  padding: 0;
  margin: -1px;
  overflow: hidden;
  clip: rect(0, 0, 0, 0);
  white-space: nowrap;
  border: 0;
}
.pp-header { display: flex; flex-direction: column; gap: 4px; flex: none; }
.pp-title { margin: 0; font-size: 20px; font-weight: 600; line-height: 1.3; letter-spacing: -0.01em; }
.pp-intro { margin: 0; font-size: 13px; line-height: 1.5; color: var(--dsw-alias-label-secondary); max-width: 68ch; }

.pp-card {
  box-sizing: border-box;
  display: flex;
  flex-direction: column;
  gap: 12px;
  flex: none;
  padding: 16px 18px;
  border: 1px solid var(--dsw-alias-border-l1);
  border-radius: 12px;
  background: var(--dsw-alias-bg-layer-1);
}
.pp-card-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; }
.pp-card-title { display: flex; align-items: center; gap: 8px; margin: 0; font-size: 15px; font-weight: 600; line-height: 1.35; }
.pp-card-sub { margin: 3px 0 0; font-size: 12px; line-height: 1.5; color: var(--dsw-alias-label-secondary); }
.pp-head-actions { display: flex; align-items: center; gap: 8px; flex: none; flex-wrap: wrap; justify-content: flex-end; }
.pp-actions-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }

.pp-button {
  box-sizing: border-box;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 6px;
  height: 30px;
  padding: 0 12px;
  border: 1px solid var(--dsw-alias-border-l1);
  border-radius: 8px;
  background: transparent;
  color: var(--dsw-alias-label-primary);
  font: inherit;
  font-size: 12.5px;
  line-height: 1;
  white-space: nowrap;
  cursor: pointer;
  transition: background 120ms ease, border-color 120ms ease, opacity 120ms ease;
}
.pp-button:hover:not(:disabled) { background: color-mix(in srgb, var(--dsw-alias-label-primary) 6%, transparent); }
.pp-button:disabled { opacity: 0.45; cursor: default; }
.pp-button:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: 1px; }
.pp-button--primary { border-color: transparent; background: var(--dsw-alias-brand-primary); color: var(--dsw-alias-bg-base); font-weight: 500; }
.pp-button--primary:hover:not(:disabled) { background: color-mix(in srgb, var(--dsw-alias-brand-primary) 86%, var(--dsw-alias-bg-base)); }
.pp-button--danger { color: var(--dsw-alias-state-error-primary); border-color: color-mix(in srgb, var(--dsw-alias-state-error-primary) 38%, transparent); }
.pp-button--danger:hover:not(:disabled) { background: color-mix(in srgb, var(--dsw-alias-state-error-primary) 8%, transparent); }

.pp-badge {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  height: 21px;
  padding: 0 8px;
  border: 1px solid transparent;
  border-radius: 999px;
  font-size: 11.5px;
  line-height: 1;
  white-space: nowrap;
}
.pp-badge__dot { width: 6px; height: 6px; border-radius: 50%; background: currentColor; flex: none; }
.pp-badge--ready { color: var(--dsw-alias-state-success-primary); background: color-mix(in srgb, var(--dsw-alias-state-success-primary) 12%, transparent); }
.pp-badge--warn { color: var(--dsw-alias-state-warn-primary); background: color-mix(in srgb, var(--dsw-alias-state-warn-primary) 12%, transparent); }
.pp-badge--idle { color: var(--dsw-alias-label-secondary); background: color-mix(in srgb, var(--dsw-alias-label-secondary) 12%, transparent); }

.pp-facts { display: grid; grid-template-columns: 118px minmax(0, 1fr); gap: 6px 12px; margin: 0; font-size: 12.5px; line-height: 1.5; }
.pp-facts dt { margin: 0; color: var(--dsw-alias-label-secondary); }
.pp-facts dd { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; margin: 0; min-width: 0; }
.pp-mono {
  max-width: 100%;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11.5px;
}
.pp-inline-tag { font-size: 11px; line-height: 1.4; color: var(--dsw-alias-label-secondary); }
.pp-inline-tag--warn { color: var(--dsw-alias-state-warn-primary); }
.pp-inline-tag--version {
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 10.5px;
}
.pp-inline-tag--link {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  height: 21px;
  padding: 0 7px;
  border: 1px solid var(--dsw-alias-border-l1);
  border-radius: 999px;
  color: var(--dsw-alias-label-secondary);
  text-decoration: none;
  white-space: nowrap;
  transition: background 120ms ease, color 120ms ease;
}
.pp-inline-tag--link:hover { background: color-mix(in srgb, var(--dsw-alias-label-primary) 6%, transparent); color: var(--dsw-alias-label-primary); }
.pp-inline-tag--link:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: 1px; }
.pp-live-dot { width: 6px; height: 6px; flex: none; border-radius: 50%; background: var(--dsw-alias-state-success-primary); }
.pp-icon-button {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  flex: none;
  width: 24px;
  height: 24px;
  padding: 0;
  border: 1px solid transparent;
  border-radius: 7px;
  background: transparent;
  color: var(--dsw-alias-label-secondary);
  font: inherit;
  line-height: 1;
  cursor: pointer;
  transition: background 120ms ease, color 120ms ease;
}
.pp-icon-button:hover:not(:disabled) { background: color-mix(in srgb, var(--dsw-alias-label-primary) 8%, transparent); color: var(--dsw-alias-label-primary); }
.pp-icon-button:disabled { cursor: default; opacity: 0.7; }
.pp-icon-button:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: 1px; }
.pp-icon-button .pp-spinner { width: 12px; height: 12px; border-width: 1.5px; }

.pp-callout {
  display: flex;
  gap: 10px;
  padding: 10px 12px;
  border: 1px solid color-mix(in srgb, var(--dsw-alias-state-warn-primary) 32%, transparent);
  border-radius: 10px;
  background: color-mix(in srgb, var(--dsw-alias-state-warn-primary) 8%, transparent);
  font-size: 12.5px;
  line-height: 1.55;
}
.pp-callout__icon { display: flex; flex: none; margin-top: 1px; color: var(--dsw-alias-state-warn-primary); }
.pp-callout__title { margin: 0 0 2px; font-size: 12.5px; font-weight: 600; }
.pp-callout__body { margin: 0; color: var(--dsw-alias-label-secondary); }

.pp-controls { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.pp-select {
  box-sizing: border-box;
  height: 30px;
  min-width: 138px;
  max-width: 220px;
  padding: 0 8px;
  border: 1px solid var(--dsw-alias-border-l1);
  border-radius: 8px;
  background: var(--dsw-alias-bg-base);
  color: var(--dsw-alias-label-primary);
  font: inherit;
  font-size: 12.5px;
  cursor: pointer;
}
.pp-select:disabled { opacity: 0.55; cursor: default; }
.pp-select:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: 1px; }
.pp-confirm { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.pp-confirm__hint { font-size: 12px; color: var(--dsw-alias-label-secondary); }

.pp-error {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 10px;
  padding: 9px 11px;
  border: 1px solid color-mix(in srgb, var(--dsw-alias-state-error-primary) 30%, transparent);
  border-radius: 9px;
  background: color-mix(in srgb, var(--dsw-alias-state-error-primary) 7%, transparent);
  color: var(--dsw-alias-state-error-primary);
  font-size: 12.5px;
  line-height: 1.5;
  overflow-wrap: anywhere;
}
.pp-error .pp-button { flex: none; color: var(--dsw-alias-state-error-primary); border-color: color-mix(in srgb, var(--dsw-alias-state-error-primary) 38%, transparent); }
.pp-note { margin: 0; font-size: 12px; line-height: 1.5; color: var(--dsw-alias-state-warn-primary); }

.pp-loading { display: flex; align-items: center; gap: 8px; font-size: 12.5px; color: var(--dsw-alias-label-secondary); }
.pp-spinner {
  width: 14px;
  height: 14px;
  flex: none;
  border: 2px solid color-mix(in srgb, var(--dsw-alias-label-secondary) 25%, transparent);
  border-top-color: var(--dsw-alias-brand-primary);
  border-radius: 50%;
  animation: pp-spin 800ms linear infinite;
}
@keyframes pp-spin { to { transform: rotate(360deg); } }
@media (prefers-reduced-motion: reduce) { .pp-spinner { animation-duration: 2.4s; } }

.pp-job-block { display: flex; flex-direction: column; gap: 6px; }
.pp-job { display: flex; align-items: center; gap: 8px; font-size: 12.5px; line-height: 1.5; color: var(--dsw-alias-label-secondary); }
.pp-job--succeeded { color: var(--dsw-alias-state-success-primary); }
.pp-job--failed { color: var(--dsw-alias-state-error-primary); }
.pp-job__dot { width: 7px; height: 7px; flex: none; border-radius: 50%; background: currentColor; }
.pp-log-head { font-size: 12px; color: var(--dsw-alias-label-secondary); }
.pp-log {
  box-sizing: border-box;
  margin: 0;
  padding: 8px 10px;
  max-height: 184px;
  overflow: auto;
  border: 1px solid var(--dsw-alias-border-l1);
  border-radius: 8px;
  background: var(--dsw-alias-bg-layer-2);
  color: var(--dsw-alias-label-secondary);
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  line-height: 1.55;
  white-space: pre-wrap;
  word-break: break-word;
  scrollbar-width: thin;
}

.pp-config { display: flex; flex-wrap: wrap; gap: 4px 14px; margin: 0; font-size: 11.5px; line-height: 1.5; color: var(--dsw-alias-label-secondary); }
.pp-config__item { display: inline-flex; align-items: center; gap: 5px; min-width: 0; }
.pp-config__key { color: var(--dsw-alias-label-secondary); }

.pp-field { display: flex; flex-direction: column; gap: 6px; min-width: 0; }
.pp-field-label { font-size: 12.5px; font-weight: 500; line-height: 1.4; color: var(--dsw-alias-label-primary); }
.pp-input {
  box-sizing: border-box;
  width: 100%;
  height: 30px;
  padding: 0 10px;
  border: 1px solid var(--dsw-alias-border-l1);
  border-radius: 8px;
  background: var(--dsw-alias-bg-base);
  color: var(--dsw-alias-label-primary);
  font: inherit;
  font-size: 12.5px;
}
.pp-input::placeholder { color: var(--dsw-alias-label-secondary); }
.pp-input:hover:not(:disabled) { border-color: var(--dsw-alias-border-l2); }
.pp-input:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: 1px; }
.pp-input:disabled { opacity: 0.55; }
.pp-input--mono { font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace; font-size: 12px; }
.pp-button-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.pp-field-eff { display: flex; align-items: baseline; gap: 8px; min-width: 0; font-size: 11.5px; line-height: 1.5; color: var(--dsw-alias-label-secondary); }
.pp-field-eff__label { flex: none; }

.pp-docs-state { display: flex; flex-direction: column; gap: 10px; flex: 1 1 auto; min-height: 0; padding: 24px clamp(20px, 3.5vw, 40px); }
.pp-panel-error { flex: none; padding: 10px clamp(20px, 3.5vw, 40px) 0; }

.pp-rail {
  display: flex;
  flex-direction: column;
  flex: none;
  width: 196px;
  min-height: 0;
  border-right: 1px solid var(--dsw-alias-border-l1);
  background: var(--dsw-alias-bg-layer-2);
}
.pp-search { position: relative; display: flex; align-items: center; flex: none; margin: 10px 10px 8px; }
.pp-search__icon { position: absolute; left: 9px; display: flex; color: var(--dsw-alias-label-secondary); pointer-events: none; }
.pp-search__input {
  box-sizing: border-box;
  width: 100%;
  height: 30px;
  padding: 0 26px 0 28px;
  border: 1px solid var(--dsw-alias-border-l1);
  border-radius: 8px;
  background: var(--dsw-alias-bg-base);
  color: var(--dsw-alias-label-primary);
  font: inherit;
  font-size: 12px;
}
.pp-search__input::placeholder { color: var(--dsw-alias-label-secondary); opacity: 0.75; }
.pp-search__input:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: 1px; }
.pp-search__clear {
  position: absolute;
  right: 5px;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 20px;
  height: 20px;
  padding: 0;
  border: 0;
  border-radius: 6px;
  background: transparent;
  color: var(--dsw-alias-label-secondary);
  font: inherit;
  font-size: 14px;
  line-height: 1;
  cursor: pointer;
}
.pp-search__clear:hover { background: color-mix(in srgb, var(--dsw-alias-label-primary) 8%, transparent); color: var(--dsw-alias-label-primary); }
.pp-search__clear:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: 1px; }
.pp-rail-list { flex: 1 1 auto; min-height: 0; overflow-y: auto; padding: 0 8px 10px; scrollbar-width: thin; }
.pp-group { margin-top: 6px; }
.pp-group__label {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 8px;
  padding: 6px 6px 3px;
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.04em;
  text-transform: uppercase;
  color: var(--dsw-alias-label-secondary);
}
.pp-group__title { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.pp-group__count { flex: none; font-weight: 500; opacity: 0.8; letter-spacing: 0; }
.pp-subgroup {
  padding: 8px 8px 2px;
  font-size: 10.5px;
  font-weight: 500;
  letter-spacing: 0.02em;
  color: var(--dsw-alias-label-secondary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.pp-item {
  box-sizing: border-box;
  display: block;
  width: 100%;
  padding: 6px 7px;
  border: 1px solid transparent;
  border-radius: 7px;
  background: transparent;
  color: var(--dsw-alias-label-primary);
  font: inherit;
  font-size: 12px;
  line-height: 1.4;
  text-align: left;
  cursor: pointer;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.pp-item__label, .pp-item__section { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.pp-item__section { margin-top: 1px; font-size: 10.5px; font-weight: 400; color: var(--dsw-alias-label-secondary); }
.pp-item:hover { background: color-mix(in srgb, var(--dsw-alias-label-primary) 6%, transparent); }
.pp-item:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: -1px; }
.pp-item[aria-current="true"] {
  background: color-mix(in srgb, var(--dsw-alias-brand-primary) 10%, transparent);
  border-color: color-mix(in srgb, var(--dsw-alias-brand-primary) 22%, transparent);
  font-weight: 500;
}
.pp-rail-none { margin: 10px 8px; font-size: 12px; line-height: 1.5; color: var(--dsw-alias-label-secondary); }

.pp-pane { display: flex; flex-direction: column; flex: 1 1 auto; min-width: 0; min-height: 0; }
.pp-pane--empty { align-items: center; justify-content: center; padding: 24px; }
.pp-pane-scroll { flex: 1 1 auto; min-height: 0; overflow-y: auto; overflow-x: hidden; padding: 12px 16px 20px; scrollbar-width: thin; }
.pp-pane-scroll .pp-loading, .pp-pane-scroll .pp-error { margin-top: 4px; }

.pp-md { font-size: 13px; line-height: 1.62; color: var(--dsw-alias-label-primary); overflow-wrap: break-word; }
.pp-md > *:first-child { margin-top: 0; }
.pp-md h1, .pp-md h2, .pp-md h3, .pp-md h4 { margin: 16px 0 8px; line-height: 1.35; font-weight: 600; scroll-margin-top: 10px; }
.pp-md h1 { font-size: 17px; letter-spacing: -0.01em; }
.pp-md h2 { font-size: 15px; }
.pp-md h3 { font-size: 13.5px; }
.pp-md h4 { font-size: 13px; color: var(--dsw-alias-label-secondary); }
.pp-md p { margin: 0 0 10px; }
.pp-md ul, .pp-md ol { margin: 0 0 10px; padding-left: 20px; }
.pp-md li { margin: 2px 0; }
.pp-md li > p { margin: 0 0 4px; }
.pp-md li > ul, .pp-md li > ol { margin-top: 3px; margin-bottom: 3px; }
.pp-md a { color: var(--dsw-alias-brand-primary); text-decoration: underline; text-underline-offset: 2px; cursor: pointer; }
.pp-md a:hover { opacity: 0.8; }
.pp-md strong { font-weight: 600; }
.pp-md del { opacity: 0.72; }
.pp-md code { font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace; font-size: 11.5px; }
.pp-md :not(pre) > code {
  padding: 1px 4px;
  border: 1px solid var(--dsw-alias-border-l1);
  border-radius: 4px;
  background: var(--dsw-alias-bg-layer-2);
  overflow-wrap: anywhere;
}
.pp-md blockquote {
  margin: 0 0 10px;
  padding: 6px 10px;
  border-left: 3px solid var(--dsw-alias-border-l2);
  border-radius: 0 6px 6px 0;
  background: color-mix(in srgb, var(--dsw-alias-bg-layer-2) 70%, transparent);
  color: var(--dsw-alias-label-secondary);
}
.pp-md blockquote > *:last-child { margin-bottom: 0; }
.pp-md hr { margin: 14px 0; border: 0; border-top: 1px solid var(--dsw-alias-border-l1); }
.pp-md-table { max-width: 100%; margin: 0 0 12px; overflow-x: auto; border: 1px solid var(--dsw-alias-border-l1); border-radius: 8px; scrollbar-width: thin; }
.pp-md table { width: 100%; border-collapse: collapse; font-size: 12px; }
.pp-md th, .pp-md td {
  padding: 6px 9px;
  border-right: 1px solid var(--dsw-alias-border-l1);
  border-bottom: 1px solid var(--dsw-alias-border-l1);
  text-align: left;
  vertical-align: top;
}
.pp-md th:last-child, .pp-md td:last-child { border-right: 0; }
.pp-md tr:last-child td { border-bottom: 0; }
.pp-md th { background: var(--dsw-alias-bg-layer-2); font-weight: 600; white-space: nowrap; }
.pp-md-anchor { display: block; height: 0; overflow: hidden; scroll-margin-top: 10px; }
.pp-md-img-alt { color: var(--dsw-alias-label-secondary); font-style: italic; }
.pp-md-link-static { text-decoration: none; color: var(--dsw-alias-label-secondary); }
.pp-md-task { margin-right: 4px; opacity: 0.75; }

.pp-code { margin: 0 0 12px; overflow: hidden; border: 1px solid var(--dsw-alias-border-l1); border-radius: 8px; background: var(--dsw-alias-bg-layer-2); }
.pp-code__head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  height: 26px;
  padding: 0 6px 0 10px;
  border-bottom: 1px solid var(--dsw-alias-border-l1);
}
.pp-code__lang {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  color: var(--dsw-alias-label-secondary);
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 10.5px;
  letter-spacing: 0.04em;
  text-transform: uppercase;
}
.pp-code__copy {
  flex: none;
  padding: 2px 6px;
  border: 0;
  border-radius: 5px;
  background: transparent;
  color: var(--dsw-alias-label-secondary);
  font: inherit;
  font-size: 11px;
  line-height: 1.5;
  cursor: pointer;
}
.pp-code__copy:hover { background: color-mix(in srgb, var(--dsw-alias-label-primary) 8%, transparent); color: var(--dsw-alias-label-primary); }
.pp-code__copy:focus-visible { outline: 2px solid var(--dsw-alias-brand-primary); outline-offset: -2px; }
.pp-code__copy[data-state="copied"] { color: var(--dsw-alias-state-success-primary); }
.pp-code__copy[data-state="failed"] { color: var(--dsw-alias-state-error-primary); }
.pp-code pre {
  margin: 0;
  padding: 10px 12px;
  overflow-x: auto;
  color: var(--dsw-alias-label-primary);
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11px;
  line-height: 1.55;
  scrollbar-width: thin;
}
.pp-code code { font-family: inherit; font-size: inherit; }

.pp-tools { display: grid; grid-template-columns: repeat(auto-fit, minmax(158px, 1fr)); gap: 10px; }
.pp-tool { min-width: 0; padding: 9px 11px; border: 1px solid var(--dsw-alias-border-l1); border-radius: 9px; background: color-mix(in srgb, var(--dsw-alias-bg-layer-2) 65%, transparent); }
.pp-tool__name {
  display: inline-block;
  color: var(--dsw-alias-label-primary);
  font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
  font-size: 11.5px;
  font-weight: 600;
}
.pp-tool__desc { margin: 4px 0 0; font-size: 12px; line-height: 1.5; color: var(--dsw-alias-label-secondary); }
.pp-hint { margin: 0; font-size: 12px; line-height: 1.5; color: var(--dsw-alias-label-secondary); }

/* ---- Main-column page: the Apache Paimon documentation reader (live official site) ---- */
.pp-panel-wrap {
  box-sizing: border-box;
  display: flex;
  flex-direction: column;
  width: 100%;
  height: 100%;
  min-height: 0;
}
.pp-panel {
  box-sizing: border-box;
  display: flex;
  flex-direction: column;
  width: 100%;
  height: 100%;
  min-height: 0;
  overflow: hidden;
  color: var(--dsw-alias-label-primary);
  background: var(--dsw-alias-bg-base);
  font-size: 14px;
  line-height: 1.6;
}
.pp-panel-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 16px;
  flex: none;
  padding: 24px clamp(20px, 3.5vw, 40px) 14px;
  border-bottom: 1px solid var(--dsw-alias-border-l1);
}
[data-platform="darwin"] .pp-panel-head { padding-top: calc(24px + var(--dsh-frame-top-clearance, 0px)); }
.pp-panel-heading { display: flex; flex-direction: column; gap: 4px; min-width: 0; }
.pp-panel-title {
  margin: 0;
  font-size: 20px;
  font-weight: 500;
  line-height: 28px;
  letter-spacing: -0.01em;
  overflow-wrap: anywhere;
}
.pp-panel-sub { margin: 0; font-size: 13px; line-height: 1.5; color: var(--dsw-alias-label-secondary); max-width: 72ch; }
.pp-panel-meta { display: flex; align-items: center; justify-content: flex-end; flex-wrap: wrap; gap: 6px; flex: none; max-width: 58%; }
.pp-panel-body { display: flex; flex: 1 1 auto; min-height: 0; }
.pp-panel-body .pp-rail { width: 264px; background: var(--dsw-alias-bg-layer-1); border-right-color: var(--dsw-alias-border-l2); }
.pp-panel-body .pp-search { margin: 14px 12px 10px; }
.pp-panel-body .pp-search__input { height: 32px; font-size: 13px; }
.pp-panel-body .pp-rail-list { padding: 0 10px 16px; }
.pp-panel-body .pp-item { padding: 7px 9px; font-size: 13px; }
.pp-panel-body .pp-group__label { padding: 10px 8px 4px; }
.pp-panel-body .pp-subgroup { padding: 9px 9px 2px; }
.pp-pane-scroll--page { padding: 0; }
.pp-doc-page {
  box-sizing: border-box;
  width: 100%;
  max-width: 960px;
  margin: 0 auto;
  padding: 24px clamp(20px, 3.5vw, 40px) 64px;
}
.pp-panel .pp-md { font-size: 14px; line-height: 1.68; }
.pp-panel .pp-md h1 { font-size: 20px; }
.pp-panel .pp-md h2 { font-size: 17px; }
.pp-panel .pp-md h3 { font-size: 15px; }
.pp-panel .pp-md h4 { font-size: 14px; }

@media (max-width: 720px) {
  .pp-panel-body { flex-direction: column; }
  .pp-panel-body .pp-rail { width: auto; max-height: 200px; border-right: 0; border-bottom: 1px solid var(--dsw-alias-border-l1); }
  .pp-rail {
    width: auto;
    max-height: 188px;
    border-right: 0;
    border-bottom: 1px solid var(--dsw-alias-border-l1);
  }
  .pp-facts { grid-template-columns: 96px minmax(0, 1fr); }
  .pp-field-eff { flex-direction: column; align-items: flex-start; gap: 2px; }
  .pp-field-eff .pp-mono { white-space: normal; overflow-wrap: anywhere; }
}
`;

    /* ------------------------------------------------------------------ *
     * Small utilities
     * ------------------------------------------------------------------ */

    function messageOf(error) {
      if (!error) return '';
      if (typeof error === 'string') return error;
      if (typeof error.message === 'string' && error.message) return error.message;
      return String(error);
    }

    function shortDate(value) {
      return typeof value === 'string' && value.length >= 10 ? value.slice(0, 10) : '';
    }

    /**
     * Descriptions are truncated first prose sentences; a cut can leave one
     * dangling code-span backtick, which would render literally. Drop it.
     */
    function dropDanglingBacktick(text) {
      const value = String(text);
      const ticks = (value.match(/`/g) || []).length;
      if (ticks % 2 === 0) return value;
      const last = value.lastIndexOf('`');
      return value.slice(0, last) + value.slice(last + 1);
    }

    /** Read an error message out of a refusal body, or fall back to the status. */
    function refusalMessage(response, body) {
      if (body && body.error && typeof body.error.message === 'string' && body.error.message) return body.error.message;
      if (body && typeof body.message === 'string' && body.message) return body.message;
      return 'HTTP ' + response.status;
    }

    /** Fetch JSON from a Host route; any non-2xx or explicit ok:false throws. */
    async function requestJson(path, init) {
      let response;
      try {
        response = await fetch(
          path,
          Object.assign(
            {
              credentials: 'same-origin',
              headers: { accept: 'application/json' },
            },
            init || {},
          ),
        );
      } catch (error) {
        throw new Error((error && error.message) || 'network request failed');
      }
      let body = null;
      try {
        body = await response.json();
      } catch (error) {
        body = null;
      }
      if (!response.ok) throw new Error(refusalMessage(response, body));
      if (body === null || typeof body !== 'object') throw new Error('invalid JSON response');
      if (body.ok !== undefined && body.ok !== true) throw new Error(refusalMessage(response, body));
      return body;
    }

    function postJson(path, payload) {
      return requestJson(path, {
        method: 'POST',
        headers: { accept: 'application/json', 'content-type': 'application/json' },
        body: JSON.stringify(payload || {}),
      });
    }

    /** Keep only the last `count` non-empty lines of a job log. */
    function tailLines(text, count) {
      if (typeof text !== 'string' || text === '') return [];
      const lines = text.replace(/\r\n/g, '\n').replace(/\r/g, '\n').split('\n');
      while (lines.length > 0 && lines[lines.length - 1].trim() === '') lines.pop();
      return lines.slice(Math.max(0, lines.length - count));
    }

    /** Version choices: latest first, then installed, then the full list. */
    function versionOptions(versions, status) {
      const out = [];
      const seen = Object.create(null);
      const push = (value) => {
        if (typeof value === 'string' && value !== '' && seen[value] !== true) {
          seen[value] = true;
          out.push(value);
        }
      };
      if (versions) {
        push(versions.latest);
        push(versions.installed);
        if (Array.isArray(versions.versions)) {
          for (const row of versions.versions) push(row && row.version);
        }
      }
      if (status && status.pypaimon) push(status.pypaimon.version);
      return out;
    }

    /** The default select value: latest, else installed, else the first known. */
    function defaultVersion(versions, status) {
      if (versions) {
        if (typeof versions.latest === 'string' && versions.latest) return versions.latest;
        if (typeof versions.installed === 'string' && versions.installed) return versions.installed;
        if (Array.isArray(versions.versions) && versions.versions.length > 0 && versions.versions[0].version) {
          return versions.versions[0].version;
        }
      }
      if (status && status.pypaimon && typeof status.pypaimon.version === 'string' && status.pypaimon.version) {
        return status.pypaimon.version;
      }
      return '';
    }

    function useAlive() {
      const alive = React.useRef(false);
      React.useEffect(() => {
        alive.current = true;
        return () => {
          alive.current = false;
        };
      }, []);
      return alive;
    }

    /* ------------------------------------------------------------------ *
     * Markdown: dependency-free GitHub-flavoured renderer.
     *
     * Blocks are parsed once per document (cached by slug + source identity)
     * and turned into React elements. Nothing is ever injected as HTML.
     * ------------------------------------------------------------------ */

    const MARKER_RE = /^(\s*)([-*+]|\d{1,9}[.)])\s+(.*)$/;
    const FENCE_RE = /^\s{0,3}(`{3,}|~{3,})(.*)$/;
    const HEADING_RE = /^ {0,3}(#{1,6})(?:\s+(.*?))?\s*$/;
    const HR_RE = /^ {0,3}([-*_])(?:\s*\1){2,}\s*$/;
    const QUOTE_RE = /^ {0,3}>\s?(.*)$/;
    const TABLE_SEP_RE = /^ {0,3}\|?\s*:?-{1,}:?\s*(?:\|\s*:?-{1,}:?\s*)*\|?\s*$/;
    const ANCHOR_RE = /^\s*<span\s+id="([^"]+)"[^>]*>\s*(?:<\/span>)?\s*$/i;

    function indentWidth(line) {
      const match = line.match(/^[ \t]*/);
      return match ? match[0].length : 0;
    }

    /** Split one table row on unescaped pipes, ignoring pipes inside code spans. */
    function splitTableRow(line) {
      let source = String(line).trim();
      if (source.charAt(0) === '|') source = source.slice(1);
      if (source.charAt(source.length - 1) === '|' && source.charAt(source.length - 2) !== '\\') {
        source = source.slice(0, -1);
      }
      const cells = [];
      let current = '';
      let inCode = false;
      let codeRun = 0;
      for (let i = 0; i < source.length; i++) {
        const ch = source.charAt(i);
        if (ch === '\\' && source.charAt(i + 1) === '|') {
          current += '|';
          i++;
          continue;
        }
        if (ch === '`') {
          let run = 1;
          while (source.charAt(i + run) === '`') run++;
          if (!inCode) {
            inCode = true;
            codeRun = run;
          } else if (run === codeRun) {
            inCode = false;
          }
          current += source.slice(i, i + run);
          i += run - 1;
          continue;
        }
        if (ch === '|' && !inCode) {
          cells.push(current.trim());
          current = '';
          continue;
        }
        current += ch;
      }
      cells.push(current.trim());
      return cells;
    }

    function tableAlignments(separator, count) {
      const cells = splitTableRow(separator);
      const out = [];
      for (let i = 0; i < count; i++) {
        const cell = (cells[i] || '').trim();
        const left = cell.charAt(0) === ':';
        const right = cell.charAt(cell.length - 1) === ':';
        out.push(left && right ? 'center' : right ? 'right' : left ? 'left' : null);
      }
      return out;
    }

    function isTableStart(lines, index) {
      if (index + 1 >= lines.length) return false;
      const head = lines[index];
      const separator = lines[index + 1];
      if (head.indexOf('|') === -1) return false;
      if (separator.indexOf('-') === -1) return false;
      return TABLE_SEP_RE.test(separator);
    }

    /** Consume the raw lines that belong to the list starting at `start`. */
    function collectListLines(lines, start) {
      const base = indentWidth(lines[start]);
      const out = [];
      let i = start;
      while (i < lines.length) {
        const line = lines[i];
        if (line.trim() === '') {
          let k = i + 1;
          while (k < lines.length && lines[k].trim() === '') k++;
          if (k < lines.length) {
            const nextIsMarker = MARKER_RE.test(lines[k]);
            const nextIndent = indentWidth(lines[k]);
            if ((nextIsMarker && nextIndent >= base) || nextIndent >= base + 2) {
              out.push('');
              i++;
              continue;
            }
          }
          break;
        }
        const marker = MARKER_RE.exec(line);
        if (marker) {
          if (marker[1].length < base) break;
          out.push(line);
          i++;
          continue;
        }
        if (indentWidth(line) >= base + 2) {
          out.push(line);
          i++;
          continue;
        }
        break;
      }
      return { lines: out, next: i };
    }

    /** Turn collected list lines into flat items; nesting stays inside each item. */
    function parseListItems(lines) {
      const items = [];
      let i = 0;
      let base = -1;
      while (i < lines.length) {
        const marker = MARKER_RE.exec(lines[i]);
        if (!marker) {
          i++;
          continue;
        }
        if (base < 0) base = marker[1].length;
        if (marker[1].length > base) {
          i++;
          continue;
        }
        const ordered = /\d/.test(marker[2]);
        const item = {
          ordered,
          start: ordered ? parseInt(marker[2], 10) : 1,
          lines: [marker[3]],
        };
        i++;
        while (i < lines.length) {
          const next = MARKER_RE.exec(lines[i]);
          if (next && next[1].length <= base) break;
          if (!next && lines[i].trim() !== '' && indentWidth(lines[i]) <= base) break;
          item.lines.push(lines[i]);
          i++;
        }
        items.push(item);
      }
      return items;
    }

    function parseBlocks(lines, depth) {
      const level = depth || 0;
      const blocks = [];
      let i = 0;
      while (i < lines.length) {
        const line = lines[i].replace(/\s+$/, '');
        if (line.trim() === '') {
          i++;
          continue;
        }

        const anchor = line.match(ANCHOR_RE);
        if (anchor) {
          blocks.push({ type: 'anchor', id: anchor[1] });
          i++;
          continue;
        }

        const fence = line.match(FENCE_RE);
        if (fence) {
          const marker = fence[1];
          const info = (fence[2] || '').trim();
          const lang = info.split(/\s+/)[0] || '';
          const closeRe = new RegExp('^\\s{0,3}' + marker.charAt(0) + '{' + marker.length + ',}\\s*$');
          const code = [];
          i++;
          while (i < lines.length && !closeRe.test(lines[i])) {
            code.push(lines[i]);
            i++;
          }
          i++;
          blocks.push({ type: 'code', lang: lang, text: code.join('\n') });
          continue;
        }

        const heading = line.match(HEADING_RE);
        if (heading) {
          blocks.push({
            type: 'heading',
            level: heading[1].length,
            text: (heading[2] || '').replace(/\s+#+\s*$/, '').trim(),
          });
          i++;
          continue;
        }

        if (HR_RE.test(line)) {
          blocks.push({ type: 'hr' });
          i++;
          continue;
        }

        if (QUOTE_RE.test(line)) {
          const quoteLines = [];
          while (i < lines.length) {
            const quoted = lines[i].match(QUOTE_RE);
            if (quoted) {
              quoteLines.push(quoted[1]);
              i++;
              continue;
            }
            if (lines[i].trim() === '' && i + 1 < lines.length && QUOTE_RE.test(lines[i + 1])) {
              quoteLines.push('');
              i++;
              continue;
            }
            break;
          }
          blocks.push({ type: 'quote', blocks: parseBlocks(quoteLines, level + 1) });
          continue;
        }

        if (isTableStart(lines, i)) {
          const header = splitTableRow(lines[i]);
          const aligns = tableAlignments(lines[i + 1], header.length);
          i += 2;
          const rows = [];
          while (
            i < lines.length &&
            lines[i].trim() !== '' &&
            lines[i].indexOf('|') !== -1 &&
            !FENCE_RE.test(lines[i]) &&
            !HEADING_RE.test(lines[i])
          ) {
            rows.push(splitTableRow(lines[i]));
            i++;
          }
          blocks.push({ type: 'table', header: header, aligns: aligns, rows: rows });
          continue;
        }

        if (MARKER_RE.test(line)) {
          const collected = collectListLines(lines, i);
          blocks.push({ type: 'list', items: parseListItems(collected.lines) });
          i = collected.next;
          continue;
        }

        const paragraph = [];
        while (i < lines.length) {
          const current = lines[i];
          if (current.trim() === '') break;
          if (paragraph.length > 0) {
            if (
              HEADING_RE.test(current) ||
              FENCE_RE.test(current) ||
              HR_RE.test(current) ||
              QUOTE_RE.test(current) ||
              MARKER_RE.test(current) ||
              ANCHOR_RE.test(current) ||
              isTableStart(lines, i)
            ) {
              break;
            }
          }
          paragraph.push(current);
          i++;
        }
        blocks.push({ type: 'paragraph', text: paragraph.join('\n') });
      }
      return blocks;
    }

    /** Heading id, GitHub-ish; docs also use <span id="..."> anchors. */
    function headingSlug(text) {
      return String(text)
        .replace(/`([^`]*)`/g, '$1')
        .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
        .replace(/[*_~]/g, '')
        .toLowerCase()
        .replace(/[^\p{L}\p{N}]+/gu, '-')
        .replace(/^-+|-+$/g, '');
    }

    /**
     * Inline tokenizer. Alternatives, in precedence order:
     *  1 escape · 2-3 code span · 4-6 image · 7-9 link · 10-11 autolink ·
     *  12 <span id> anchor · 13 <br> · 14 html comment · 15 structural tag ·
     *  16 bold-italic · 17 bold · 18 strike · 19 italic.
     */
    const INLINE_PATTERN = [
      '\\\\([\\\\`*_{}\\[\\]()#+\\-.!~|<>])',
      '(`+)([\\s\\S]*?)\\2',
      '!\\[([^\\]]*)\\]\\(([^)\\s]*)(?:\\s+"([^"]*)")?\\)',
      '\\[((?:[^\\[\\]]|\\[[^\\]]*\\])*)\\]\\(([^)\\s]*)(?:\\s+"([^"]*)")?\\)',
      '<(https?://[^>\\s]+)>',
      '<(mailto:[^>\\s]+)>',
      '<span\\s+id="([^"]+)"[^>]*>\\s*(?:<\\/span>)?',
      '<br\\s*/?>',
      '<!--[\\s\\S]*?-->',
      '</?(?:span|a|div|p|details|summary|kbd|sub|sup|code|pre|hr|center|figure|figcaption)\\b[^>]*>',
      '\\*\\*\\*([^*]+?)\\*\\*\\*',
      '\\*\\*([\\s\\S]+?)\\*\\*',
      '~~([\\s\\S]+?)~~',
      '\\*([^*\\n]+?)\\*',
    ].join('|');
    const INLINE_RE = new RegExp(INLINE_PATTERN, 'g');

    function childKey(prefix, index) {
      return prefix + 'i' + index;
    }

    function renderLink(text, href, helpers, prefix, index, depth) {
      const label = renderInline(text, helpers, prefix + 'l' + index, depth + 1);
      const raw = String(href || '');
      const key = childKey(prefix, index);
      if (raw.indexOf('doc:') === 0) {
        const slug = raw.slice(4).split('#')[0];
        return h(
          'a',
          {
            key: key,
            href: '#',
            className: 'pp-md-link',
            title: slug,
            onClick: (event) => {
              event.preventDefault();
              helpers.onOpenDoc(slug);
            },
          },
          label,
        );
      }
      if (/^https?:\/\//i.test(raw)) {
        return h(
          'a',
          { key: key, href: raw, target: '_blank', rel: 'noopener noreferrer', className: 'pp-md-link' },
          label,
        );
      }
      if (raw.charAt(0) === '#') {
        const id = raw.slice(1);
        return h(
          'a',
          {
            key: key,
            href: raw,
            className: 'pp-md-link',
            onClick: (event) => {
              event.preventDefault();
              helpers.scrollToAnchor(id);
            },
          },
          label,
        );
      }
      if (/^mailto:/i.test(raw)) {
        return h('a', { key: key, href: raw, rel: 'noreferrer' }, label);
      }
      if (raw === '') return h('span', { key: key, className: 'pp-md-link pp-md-link-static' }, label);
      return h('a', { key: key, href: raw, target: '_blank', rel: 'noopener noreferrer' }, label);
    }

    function renderInline(text, helpers, prefix, depth) {
      const out = [];
      if (text === undefined || text === null || text === '') return out;
      const level = depth || 0;
      const source = String(text).replace(/\n/g, ' ');
      if (level > 8) {
        out.push(source);
        return out;
      }
      let index = 0;
      while (index < source.length) {
        INLINE_RE.lastIndex = index;
        const match = INLINE_RE.exec(source);
        if (!match) {
          out.push(source.slice(index));
          break;
        }
        if (match.index > index) out.push(source.slice(index, match.index));
        index = INLINE_RE.lastIndex;
        const key = childKey(prefix, out.length);

        if (match[1] !== undefined) {
          out.push(match[1]);
          continue;
        }
        if (match[2] !== undefined) {
          let code = match[3];
          if (code.length > 2 && code.charAt(0) === ' ' && code.charAt(code.length - 1) === ' ') {
            code = code.slice(1, -1);
          }
          out.push(h('code', { key: key }, code));
          continue;
        }
        if (match[4] !== undefined) {
          out.push(h('em', { key: key, className: 'pp-md-img-alt' }, match[4] || ''));
          continue;
        }
        if (match[7] !== undefined) {
          out.push(renderLink(match[7], match[8], helpers, prefix, out.length, level));
          continue;
        }
        if (match[10] !== undefined) {
          out.push(
            h('a', { key: key, href: match[10], target: '_blank', rel: 'noopener noreferrer' }, match[10]),
          );
          continue;
        }
        if (match[11] !== undefined) {
          out.push(h('a', { key: key, href: match[11], rel: 'noreferrer' }, match[11]));
          continue;
        }
        if (match[12] !== undefined) {
          out.push(h('span', { key: key, id: match[12], className: 'pp-md-anchor' }));
          continue;
        }
        if (match[13] !== undefined) {
          out.push(h('strong', { key: key }, renderInline(match[13], helpers, prefix + 'bb' + index, level + 1)));
          continue;
        }
        if (match[14] !== undefined) {
          out.push(h('strong', { key: key }, renderInline(match[14], helpers, prefix + 'b' + index, level + 1)));
          continue;
        }
        if (match[15] !== undefined) {
          out.push(h('del', { key: key }, renderInline(match[15], helpers, prefix + 's' + index, level + 1)));
          continue;
        }
        if (match[16] !== undefined) {
          out.push(h('em', { key: key }, renderInline(match[16], helpers, prefix + 'e' + index, level + 1)));
          continue;
        }
        // Capture-free alternatives: <br>, HTML comments, and structural tags.
        if (/^<br/i.test(match[0])) {
          out.push(h('br', { key: key }));
          continue;
        }
        // Comments and structural tags are dropped; their text is escaped.
        continue;
      }
      return out;
    }

    function renderList(block, helpers, prefix) {
      const groups = [];
      let current = null;
      block.items.forEach((item, itemIndex) => {
        if (!current || current.ordered !== item.ordered) {
          current = { ordered: item.ordered, start: item.start, items: [] };
          groups.push(current);
        }
        current.items.push({ item: item, index: itemIndex });
      });

      return groups.map((group, groupIndex) => {
        const listKey = prefix + 'g' + groupIndex;
        const ordered = group.ordered;
        const props = { key: listKey, className: ordered ? 'pp-md-ol' : 'pp-md-ul' };
        if (ordered && typeof group.start === 'number' && group.start !== 1) props.start = group.start;
        const children = group.items.map((entry) => {
          const item = entry.item;
          const itemPrefix = prefix + 'g' + groupIndex + 'i' + entry.index + '-';
          const itemKey = itemPrefix + 'li';
          const lines = item.lines;
          const firstLine = lines.length > 0 ? lines[0] : '';
          let rest = lines.slice(1);

          let minIndent = Infinity;
          for (const line of rest) {
            if (line.trim() !== '') minIndent = Math.min(minIndent, indentWidth(line));
          }
          if (minIndent !== Infinity && minIndent > 0) {
            rest = rest.map((line) => (line.trim() === '' ? '' : line.slice(Math.min(minIndent, indentWidth(line)))));
          }

          const lead = [firstLine];
          let cursor = 0;
          while (cursor < rest.length) {
            const line = rest[cursor];
            if (line.trim() === '') break;
            if (MARKER_RE.test(line)) break;
            if (QUOTE_RE.test(line)) break;
            if (FENCE_RE.test(line)) break;
            if (HEADING_RE.test(line)) break;
            if (HR_RE.test(line)) break;
            if (isTableStart(rest, cursor)) break;
            lead.push(line);
            cursor++;
          }

          const nestedLines = rest.slice(cursor);
          const nested = nestedLines.length > 0 ? parseBlocks(nestedLines, 1) : [];

          const leadText = lead.join(' ').trim();
          const task = leadText.match(/^\[([ xX])\]\s+(.*)$/);
          const inlineNodes = task
            ? [
                h(
                  'span',
                  { key: itemPrefix + 'task', className: 'pp-md-task', 'aria-hidden': true },
                  task[1].toLowerCase() === 'x' ? '☑' : '☐',
                ),
                ...renderInline(task[2], helpers, itemPrefix),
              ]
            : renderInline(leadText, helpers, itemPrefix);

          const childrenOfItem = [h('span', { key: itemPrefix + 'text' }, inlineNodes)];
          if (nested.length > 0) {
            childrenOfItem.push(
              h(
                'div',
                { key: itemPrefix + 'nested', className: 'pp-md-nested' },
                renderBlocks(nested, helpers, itemPrefix + 'n'),
              ),
            );
          }
          return h('li', { key: itemKey }, childrenOfItem);
        });
        return h(ordered ? 'ol' : 'ul', props, children);
      });
    }

    function renderBlocks(blocks, helpers, prefix) {
      const nodes = [];
      for (let index = 0; index < blocks.length; index++) {
        const block = blocks[index];
        const key = prefix + 'b' + index;
        if (block.type === 'heading') {
          const level = Math.min(Math.max(block.level, 1), 4);
          const id = headingSlug(block.text) || undefined;
          nodes.push(
            h(
              'h' + level,
              { key: key, id: id },
              renderInline(block.text, helpers, key + '-'),
            ),
          );
          continue;
        }
        if (block.type === 'paragraph') {
          nodes.push(h('p', { key: key }, renderInline(block.text, helpers, key + '-')));
          continue;
        }
        if (block.type === 'code') {
          nodes.push(
            h(CodeBlock, {
              key: key,
              code: block.text,
              lang: block.lang,
              labels: {
                copy: helpers.t('docs.copy'),
                copied: helpers.t('docs.copied'),
                failed: helpers.t('docs.copyFailed'),
              },
            }),
          );
          continue;
        }
        if (block.type === 'quote') {
          nodes.push(h('blockquote', { key: key }, renderBlocks(block.blocks, helpers, key + '-')));
          continue;
        }
        if (block.type === 'hr') {
          nodes.push(h('hr', { key: key }));
          continue;
        }
        if (block.type === 'anchor') {
          nodes.push(h('span', { key: key, id: block.id, className: 'pp-md-anchor' }));
          continue;
        }
        if (block.type === 'table') {
          const headerCells = block.header.map((cell, cellIndex) =>
            h(
              'th',
              {
                key: key + 'h' + cellIndex,
                style: block.aligns[cellIndex] ? { textAlign: block.aligns[cellIndex] } : undefined,
              },
              renderInline(cell, helpers, key + 'h' + cellIndex + '-'),
            ),
          );
          const bodyRows = block.rows.map((row, rowIndex) =>
            h(
              'tr',
              { key: key + 'r' + rowIndex },
              block.header.map((ignored, cellIndex) =>
                h(
                  'td',
                  {
                    key: key + 'r' + rowIndex + 'c' + cellIndex,
                    style: block.aligns[cellIndex] ? { textAlign: block.aligns[cellIndex] } : undefined,
                  },
                  renderInline(row[cellIndex] || '', helpers, key + 'r' + rowIndex + 'c' + cellIndex + '-'),
                ),
              ),
            ),
          );
          nodes.push(
            h(
              'div',
              { key: key, className: 'pp-md-table' },
              h(
                'table',
                null,
                h('thead', null, h('tr', null, headerCells)),
                bodyRows.length > 0 ? h('tbody', null, bodyRows) : null,
              ),
            ),
          );
          continue;
        }
        if (block.type === 'list') {
          nodes.push(...renderList(block, helpers, key + '-'));
          continue;
        }
      }
      return nodes;
    }

    /** Parsed-block cache keyed by doc slug; validated by source identity. */
    const docAstCache = new Map();

    function astForDoc(slug, markdown) {
      const key = slug || '';
      const hit = docAstCache.get(key);
      if (hit && hit.markdown === markdown) return hit.ast;
      const ast = parseBlocks(String(markdown).split(/\r?\n/), 0);
      docAstCache.set(key, { markdown: markdown, ast: ast });
      return ast;
    }

    /** Fetched-doc cache so revisiting a doc in a session never refetches. */
    const docCache = new Map();

    /* ------------------------------------------------------------------ *
     * Components
     * ------------------------------------------------------------------ */

    function Spinner() {
      return h('span', { className: 'pp-spinner', 'aria-hidden': true });
    }

    function CodeBlock(props) {
      const code = typeof props.code === 'string' ? props.code : '';
      const labels = props.labels || { copy: 'Copy', copied: 'Copied', failed: 'Copy failed' };
      const alive = useAlive();
      const [state, setState] = React.useState('idle');
      const timer = React.useRef(null);

      React.useEffect(
        () => () => {
          if (timer.current !== null) {
            clearTimeout(timer.current);
            timer.current = null;
          }
        },
        [],
      );

      function settle(next) {
        if (!alive.current) return;
        setState(next);
        if (timer.current !== null) clearTimeout(timer.current);
        timer.current = setTimeout(() => {
          timer.current = null;
          if (alive.current) setState('idle');
        }, 1600);
      }

      function handleCopy() {
        try {
          if (
            typeof navigator !== 'undefined' &&
            navigator.clipboard &&
            typeof navigator.clipboard.writeText === 'function'
          ) {
            navigator.clipboard.writeText(code).then(
              () => settle('copied'),
              () => settle('failed'),
            );
          } else {
            settle('failed');
          }
        } catch (error) {
          settle('failed');
        }
      }

      const label = state === 'copied' ? labels.copied : state === 'failed' ? labels.failed : labels.copy;
      return h(
        'div',
        { className: 'pp-code' },
        h(
          'div',
          { className: 'pp-code__head' },
          h('span', { className: 'pp-code__lang' }, props.lang || 'text'),
          h(
            'button',
            {
              type: 'button',
              className: 'pp-code__copy',
              'data-state': state,
              onClick: handleCopy,
              'aria-label': labels.copy,
            },
            label,
          ),
        ),
        h('pre', null, h('code', null, code)),
      );
    }

    /** One documentation pane; memoised so search typing never re-renders it. */
    const DocPane = React.memo(function DocPane(props) {
      const doc = props.doc;
      const phase = props.phase;
      const error = props.error;
      const t = props.t;
      const scrollRef = React.useRef(null);

      const helpers = React.useMemo(
        () => ({
          t: t,
          onOpenDoc: props.onOpenDoc,
          scrollToAnchor(id) {
            const container = scrollRef.current;
            if (!container || !id) return;
            let node = null;
            try {
              node = container.querySelector('[id="' + String(id).replace(/["\\]/g, '\\$&') + '"]');
            } catch (queryError) {
              node = null;
            }
            if (node && typeof node.scrollIntoView === 'function') {
              node.scrollIntoView({ block: 'start', behavior: 'smooth' });
            }
          },
        }),
        [t, props.onOpenDoc],
      );

      const blocks = React.useMemo(() => {
        if (!doc || typeof doc.markdown !== 'string') return null;
        const ast = astForDoc(doc.slug || '', doc.markdown);
        return renderBlocks(ast, helpers, 'md-');
      }, [doc, helpers, props.localeRev]);

      const content =
        phase === 'loading'
          ? h('div', { className: 'pp-loading' }, h(Spinner, null), t('docs.loadingDoc'))
          : phase === 'error'
            ? h(
                'div',
                { className: 'pp-error' },
                h('span', null, error || t('docs.loadFailedDoc')),
                h(
                  'button',
                  { type: 'button', className: 'pp-button', onClick: props.onRetry },
                  t('docs.retry'),
                ),
              )
            : h('div', { className: 'pp-md' }, blocks);

      /* The panel header carries the open document's title and description, so the pane holds the
       * markdown body alone, centred on a readable measure. */
      return h(
        'div',
        { className: 'pp-pane' },
        h(
          'div',
          { className: 'pp-pane-scroll pp-pane-scroll--page', ref: scrollRef },
          h('div', { className: 'pp-doc-page' }, content),
        ),
      );
    });

    function DocsBrowser(props) {
      const t = props.t;
      const localeRev = props.localeRev;
      const alive = useAlive();
      const [index, setIndex] = React.useState(null);
      const [indexPhase, setIndexPhase] = React.useState('loading');
      const [indexError, setIndexError] = React.useState('');
      const [query, setQuery] = React.useState('');
      const [slug, setSlug] = React.useState('');
      const [doc, setDoc] = React.useState(null);
      const [docPhase, setDocPhase] = React.useState('idle');
      const [docError, setDocError] = React.useState('');
      const [docReload, setDocReload] = React.useState(0);
      const shownRef = React.useRef('');
      const slugRef = React.useRef('');
      /** Guards a second concurrent catalog request (mount + refresh click, locale remount). */
      const indexBusyRef = React.useRef(false);
      const indexRef = React.useRef(null);

      const loadIndex = React.useCallback(
        async (force) => {
          if (indexBusyRef.current) return;
          indexBusyRef.current = true;
          setIndexPhase('loading');
          setIndexError('');
          try {
            const data = await requestJson(ROUTES.docsIndex + (force ? '?refresh=1' : ''));
            if (!alive.current) return;
            const next = {
              generatedAt: typeof data.generatedAt === 'string' ? data.generatedAt : null,
              builtAt: typeof data.builtAt === 'string' ? data.builtAt : null,
              source: typeof data.source === 'string' ? data.source : '',
              baseUrl: typeof data.baseUrl === 'string' ? data.baseUrl.replace(/\/+$/, '') : '',
              version: typeof data.version === 'string' ? data.version : '',
              versions: Array.isArray(data.versions) ? data.versions : [],
              stale: data.stale === true,
              warnings: Array.isArray(data.warnings) ? data.warnings : [],
              sections: Array.isArray(data.sections) ? data.sections : null,
              docs: Array.isArray(data.docs) ? data.docs : [],
            };
            indexRef.current = next;
            setIndex(next);
            setIndexPhase('ready');
          } catch (error) {
            if (!alive.current) return;
            setIndexError(messageOf(error));
            setIndexPhase(indexRef.current ? 'ready' : 'error');
          } finally {
            indexBusyRef.current = false;
          }
        },
        [alive],
      );

      React.useEffect(() => {
        loadIndex(false);
      }, [loadIndex]);

      /**
       * Section metadata from the v2 index. `null` means the index is the old
       * shape (no `sections` array); the rail then falls back to SECTION_ORDER
       * and the localized `section.<key>` dictionary entries.
       */
      const sectionMeta = React.useMemo(() => {
        const rows = index && Array.isArray(index.sections) ? index.sections : null;
        if (!rows || rows.length === 0) return null;
        const map = new Map();
        rows.forEach((row, position) => {
          if (!row || typeof row.key !== 'string' || row.key === '' || map.has(row.key)) return;
          map.set(row.key, {
            key: row.key,
            title: typeof row.title === 'string' && row.title ? row.title : '',
            order: typeof row.order === 'number' ? row.order : null,
            position: position,
          });
        });
        return map.size > 0 ? map : null;
      }, [index]);

      const sectionTitle = React.useCallback(
        (section) => {
          const key = String(section || '');
          const meta = sectionMeta ? sectionMeta.get(key) : null;
          if (meta && meta.title) return meta.title;
          const fallback = 'section.' + key;
          const label = t(fallback);
          return label === fallback ? key : label;
        },
        [sectionMeta, t],
      );

      const ordered = React.useMemo(() => {
        const docs = index && Array.isArray(index.docs) ? index.docs.slice() : [];
        const rank = (doc) => {
          const section = String(doc.section || '');
          if (sectionMeta) {
            const meta = sectionMeta.get(section);
            if (!meta) return [Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER];
            return [meta.order === null ? Number.MAX_SAFE_INTEGER : meta.order, meta.position];
          }
          const position = SECTION_ORDER.indexOf(section);
          return [position === -1 ? SECTION_ORDER.length + 1 : position, 0];
        };
        docs.sort((left, right) => {
          const leftRank = rank(left);
          const rightRank = rank(right);
          if (leftRank[0] !== rightRank[0]) return leftRank[0] - rightRank[0];
          if (leftRank[1] !== rightRank[1]) return leftRank[1] - rightRank[1];
          const leftOrder = typeof left.order === 'number' ? left.order : 0;
          const rightOrder = typeof right.order === 'number' ? right.order : 0;
          if (leftOrder !== rightOrder) return leftOrder - rightOrder;
          return String(left.title || '').localeCompare(String(right.title || ''));
        });
        return docs;
      }, [index, sectionMeta]);

      const haystacks = React.useMemo(() => {
        const map = new Map();
        for (const docEntry of ordered) {
          const section = String(docEntry.section || '');
          const titles = [sectionTitle(section), EN['section.' + section], ZH['section.' + section]];
          const haystack = [docEntry.title, docEntry.description, docEntry.group, section]
            .concat(titles)
            .filter((part) => typeof part === 'string' && part)
            .join(' ')
            .toLowerCase();
          map.set(docEntry.slug, haystack);
        }
        return map;
      }, [ordered, sectionTitle]);

      const normalizedQuery = query.trim().toLowerCase();
      const filtered = React.useMemo(() => {
        if (!normalizedQuery) return ordered;
        return ordered.filter((docEntry) => {
          const haystack = haystacks.get(docEntry.slug) || '';
          return haystack.indexOf(normalizedQuery) !== -1;
        });
      }, [ordered, haystacks, normalizedQuery]);

      /** Grouped rail (empty query). Groups follow the sorted doc order. */
      const groups = React.useMemo(() => {
        const buckets = new Map();
        for (const docEntry of filtered) {
          const section = String(docEntry.section || 'reference');
          if (!buckets.has(section)) buckets.set(section, []);
          buckets.get(section).push(docEntry);
        }
        return Array.from(buckets.entries()).map(([section, docs]) => ({ section: section, docs: docs }));
      }, [filtered]);

      /** Flat result list (non-empty query), capped so the rail stays usable. */
      const searchResults = React.useMemo(
        () => (normalizedQuery ? filtered.slice(0, SEARCH_LIMIT) : []),
        [filtered, normalizedQuery],
      );

      const selectDoc = React.useCallback((next) => {
        if (typeof next !== 'string' || next === '') return;
        slugRef.current = next;
        setSlug(next);
      }, []);

      const inlineHelpers = React.useMemo(
        () => ({
          t: t,
          onOpenDoc: selectDoc,
          scrollToAnchor() {
            // The panel header never carries anchors; in-document anchors scroll the pane.
          },
        }),
        [t, selectDoc],
      );

      React.useEffect(() => {
        if (slug) return;
        if (ordered.length === 0) return;
        /* The official catalog is order-sensitive: open its landing page when present. */
        const preferred = ordered.find((entry) => entry.slug === 'index') ?? ordered[0];
        selectDoc(preferred.slug);
      }, [ordered, slug, selectDoc]);

      React.useEffect(() => {
        if (!slug) return undefined;
        if (shownRef.current === slug) return undefined;
        const cached = docCache.get(slug);
        if (cached) {
          shownRef.current = slug;
          setDoc(cached);
          setDocPhase('ready');
          setDocError('');
          return undefined;
        }
        let cancelled = false;
        setDoc(null);
        setDocPhase('loading');
        setDocError('');
        (async () => {
          try {
            const data = await requestJson(ROUTES.docsRead + encodeURIComponent(slug));
            if (cancelled || !alive.current) return;
            if (slugRef.current !== slug) return;
            docCache.set(slug, data);
            shownRef.current = slug;
            setDoc(data);
            setDocPhase('ready');
          } catch (error) {
            if (cancelled || !alive.current) return;
            if (slugRef.current !== slug) return;
            setDocPhase('error');
            setDocError(messageOf(error));
          }
        })();
        return () => {
          cancelled = true;
        };
      }, [slug, docReload, alive]);

      const retryDoc = React.useCallback(() => {
        if (!slugRef.current) return;
        docCache.delete(slugRef.current);
        shownRef.current = '';
        setDocReload((previous) => previous + 1);
      }, []);

      /**
       * One section's documents in official catalog order. A muted subgroup label is inserted
       * whenever the official sidebar category (`doc.group`) changes; empty groups
       * (sitemap-recovered pages) carry no label.
       */
      const renderSectionItems = (docs) => {
        const nodes = [];
        let group = '';
        for (const docEntry of docs) {
          const nextGroup = typeof docEntry.group === 'string' ? docEntry.group.trim() : '';
          if (nextGroup && nextGroup !== group) {
            nodes.push(
              h(
                'div',
                { key: 'subgroup-' + docEntry.slug, className: 'pp-subgroup', title: nextGroup },
                nextGroup,
              ),
            );
          }
          group = nextGroup;
          nodes.push(
            h(
              'button',
              {
                key: docEntry.slug,
                type: 'button',
                className: 'pp-item',
                'aria-current': docEntry.slug === slug ? 'true' : undefined,
                title: docEntry.description || docEntry.title || docEntry.slug,
                onClick: () => selectDoc(docEntry.slug),
              },
              docEntry.title || docEntry.slug,
            ),
          );
        }
        return nodes;
      };

      let body = null;
      if (indexPhase === 'error' && !index) {
        body = h(
          'div',
          { className: 'pp-docs-state' },
          h(
            'div',
            { className: 'pp-error' },
            h('span', null, indexError || t('docs.loadFailedIndex')),
            h(
              'button',
              { type: 'button', className: 'pp-button', onClick: () => loadIndex(false) },
              t('docs.retry'),
            ),
          ),
        );
      } else if (!index) {
        body = h(
          'div',
          { className: 'pp-docs-state' },
          h('div', { className: 'pp-loading' }, h(Spinner, null), t('docs.loadingIndex')),
          h('p', { className: 'pp-hint' }, t('docs.loadingIndexHint')),
        );
      } else if (ordered.length === 0) {
        body = h(
          'div',
          { className: 'pp-docs-state' },
          h('p', { className: 'pp-hint' }, t('docs.empty')),
          h(
            'div',
            { className: 'pp-actions-row' },
            h(
              'button',
              { type: 'button', className: 'pp-button', onClick: () => loadIndex(true) },
              t('docs.refresh'),
            ),
          ),
        );
      } else {
        const rail = h(
          'div',
          { className: 'pp-rail' },
          h(
            'div',
            { className: 'pp-search' },
            h(
              'span',
              { className: 'pp-search__icon', 'aria-hidden': true },
              h(
                'svg',
                {
                  width: 12,
                  height: 12,
                  viewBox: '0 0 24 24',
                  fill: 'none',
                  stroke: 'currentColor',
                  strokeWidth: 2,
                  strokeLinecap: 'round',
                  strokeLinejoin: 'round',
                  focusable: false,
                },
                h('circle', { cx: 11, cy: 11, r: 7 }),
                h('path', { d: 'm20 20-3.6-3.6' }),
              ),
            ),
            h('input', {
              type: 'search',
              className: 'pp-search__input',
              value: query,
              placeholder: t('docs.searchPlaceholder'),
              'aria-label': t('docs.searchLabel'),
              spellCheck: false,
              onChange: (event) => setQuery(event.target.value),
            }),
            query
              ? h(
                  'button',
                  {
                    type: 'button',
                    className: 'pp-search__clear',
                    onClick: () => setQuery(''),
                    'aria-label': t('docs.clearSearch'),
                  },
                  '×',
                )
              : null,
          ),
          h(
            'div',
            { className: 'pp-rail-list' },
            normalizedQuery
              ? filtered.length === 0
                ? h('p', { className: 'pp-rail-none' }, t('docs.noResults'))
                : searchResults.map((docEntry) =>
                    h(
                      'button',
                      {
                        key: docEntry.slug,
                        type: 'button',
                        className: 'pp-item pp-item--result',
                        'aria-current': docEntry.slug === slug ? 'true' : undefined,
                        title: docEntry.description || docEntry.title || docEntry.slug,
                        onClick: () => selectDoc(docEntry.slug),
                      },
                      h('span', { className: 'pp-item__label' }, docEntry.title || docEntry.slug),
                      h(
                        'span',
                        { className: 'pp-item__section' },
                        sectionTitle(String(docEntry.section || '')),
                      ),
                    ),
                  )
              : groups.map((group) =>
                  h(
                    'div',
                    { key: 'group-' + group.section, className: 'pp-group' },
                    h(
                      'div',
                      { className: 'pp-group__label' },
                      h('span', { className: 'pp-group__title' }, sectionTitle(group.section)),
                      h('span', { className: 'pp-group__count' }, String(group.docs.length)),
                    ),
                    renderSectionItems(group.docs),
                  ),
                ),
          ),
        );

        const pane = slug
          ? h(DocPane, {
              key: slug,
              doc: doc,
              phase: docPhase,
              error: docError,
              t: t,
              localeRev: localeRev,
              fallbackTitle: t('docs.loadingDoc'),
              onOpenDoc: selectDoc,
              onRetry: retryDoc,
            })
          : h(
              'div',
              { className: 'pp-pane pp-pane--empty' },
              h('p', { className: 'pp-hint' }, t('docs.pick')),
            );

        body = h('div', { className: 'pp-panel-body' }, rail, pane);
      }

      const updatedAt = index ? index.builtAt || index.generatedAt || '' : '';
      const updatedTag = updatedAt
        ? h(
            'span',
            { className: 'pp-inline-tag', title: updatedAt },
            t('docs.updated', { date: shortDate(updatedAt) }),
          )
        : null;
      const staleTag =
        index && index.stale
          ? h(
              'span',
              {
                className: 'pp-inline-tag pp-inline-tag--warn',
                title: index.warnings[0] || t('docs.staleHint'),
              },
              t('docs.stale'),
            )
          : null;
      const versionTag =
        index && index.version
          ? h(
              'span',
              {
                className: 'pp-inline-tag pp-inline-tag--version',
                title: t('docs.versionTitle', { version: index.version }),
              },
              index.version,
            )
          : null;
      /* The source tag links to the official documentation root for the catalog's version. */
      const siteHref =
        index && index.baseUrl && index.version ? index.baseUrl + '/docs/' + index.version + '/' : '';
      const siteLink = siteHref
        ? h(
            'a',
            {
              className: 'pp-inline-tag pp-inline-tag--link',
              href: siteHref,
              target: '_blank',
              rel: 'noopener noreferrer',
              title: t('docs.liveTitle', { source: index.source || 'paimon.apache.org' }),
            },
            h('span', { className: 'pp-live-dot', 'aria-hidden': true }),
            t('docs.live'),
          )
        : null;
      const countTag =
        ordered.length > 0
          ? h('span', { className: 'pp-inline-tag' }, t('docs.count', { count: ordered.length }))
          : null;
      const refreshing = indexPhase === 'loading';
      const refreshButton = h(
        'button',
        {
          type: 'button',
          className: 'pp-icon-button',
          onClick: () => loadIndex(true),
          disabled: refreshing,
          title: t('docs.refresh'),
          'aria-label': t('docs.refresh'),
          'aria-busy': refreshing ? 'true' : undefined,
        },
        refreshing
          ? h(Spinner, null)
          : h(
              'svg',
              {
                width: 13,
                height: 13,
                viewBox: '0 0 24 24',
                fill: 'none',
                stroke: 'currentColor',
                strokeWidth: 2,
                strokeLinecap: 'round',
                strokeLinejoin: 'round',
                'aria-hidden': true,
                focusable: false,
              },
              h('path', { d: 'M20 11a8 8 0 1 0-2.6 5.9' }),
              h('path', { d: 'M20 4v7h-7' }),
            ),
      );
      const indexErrorStrip =
        index && indexError
          ? h(
              'div',
              { className: 'pp-panel-error' },
              h(
                'div',
                { className: 'pp-error' },
                h('span', null, indexError),
                h(
                  'button',
                  { type: 'button', className: 'pp-button', onClick: () => loadIndex(true) },
                  t('docs.retry'),
                ),
              ),
            )
          : null;

      /* The header reflects the open document; the rail is the catalog. */
      const heading = doc && doc.title ? doc.title : t('docs.title');
      const subheading = doc && doc.description
        ? renderInline(dropDanglingBacktick(doc.description), inlineHelpers, 'panel-desc-')
        : t('docs.subtitle');

      return h(
        'section',
        { className: 'pp-panel', 'aria-label': t('docs.title') },
        h(
          'header',
          { className: 'pp-panel-head' },
          h(
            'div',
            { className: 'pp-panel-heading' },
            h('h1', { className: 'pp-panel-title' }, heading),
            h('p', { className: 'pp-panel-sub' }, subheading),
          ),
          h(
            'div',
            { className: 'pp-panel-meta' },
            siteLink,
            versionTag,
            staleTag,
            updatedTag,
            countTag,
            refreshButton,
          ),
        ),
        indexErrorStrip,
        body,
      );
    }

    function EnvironmentCard(props) {
      const t = props.t;
      const alive = useAlive();
      const [status, setStatus] = React.useState(null);
      const [statusPhase, setStatusPhase] = React.useState('loading');
      const [statusError, setStatusError] = React.useState('');
      const [versions, setVersions] = React.useState(null);
      const [versionsPhase, setVersionsPhase] = React.useState('loading');
      const [versionsError, setVersionsError] = React.useState('');
      const [selected, setSelected] = React.useState('');
      const [job, setJob] = React.useState(null);
      const [busy, setBusy] = React.useState('');
      const [actionError, setActionError] = React.useState('');
      const [confirming, setConfirming] = React.useState(false);
      const logRef = React.useRef(null);
      const refreshedRef = React.useRef(false);
      const touchedRef = React.useRef(false);

      const loadStatus = React.useCallback(
        async (silent) => {
          if (!silent) setStatusPhase('loading');
          try {
            const data = await requestJson(ROUTES.status);
            if (!alive.current) return;
            setStatus(data);
            setStatusPhase('ready');
            setStatusError('');
            const fresh = data && data.install && data.install.state && data.install.state !== 'idle' ? data.install : null;
            if (fresh) {
              setJob((previous) => {
                if (previous && previous.state === 'running') return previous;
                if (fresh.state === 'running') {
                  refreshedRef.current = false;
                  return fresh;
                }
                if (previous && previous.state === fresh.state && previous.endedAt === fresh.endedAt) return previous;
                return fresh;
              });
            }
          } catch (error) {
            if (!alive.current) return;
            setStatusError(messageOf(error));
            setStatusPhase((previous) => (previous === 'ready' ? 'ready' : 'error'));
          }
        },
        [alive],
      );

      const loadVersions = React.useCallback(
        async (refresh) => {
          setVersionsPhase('loading');
          try {
            const data = await requestJson(ROUTES.versions + (refresh ? '?refresh=1' : ''));
            if (!alive.current) return;
            setVersions(data);
            setVersionsPhase('ready');
            setVersionsError('');
          } catch (error) {
            if (!alive.current) return;
            setVersionsError(messageOf(error));
            setVersionsPhase((previous) => (previous === 'ready' ? 'ready' : 'error'));
          }
        },
        [alive],
      );

      React.useEffect(() => {
        loadStatus(false);
        loadVersions(false);
      }, [loadStatus, loadVersions]);

      React.useEffect(() => {
        if (touchedRef.current) return;
        const next = defaultVersion(versions, status);
        if (next) setSelected(next);
      }, [versions, status]);

      const jobState = job && job.state ? job.state : '';

      React.useEffect(() => {
        if (jobState !== 'running') return undefined;
        let cancelled = false;
        const poll = async () => {
          try {
            const data = await requestJson(ROUTES.install);
            if (cancelled || !alive.current) return;
            const next = data && data.job ? data.job : null;
            if (!next) return;
            setJob(next);
            if (next.state === 'succeeded' && !refreshedRef.current) {
              refreshedRef.current = true;
              loadStatus(true);
              loadVersions(true);
            }
          } catch (error) {
            if (!cancelled && alive.current) setActionError(messageOf(error));
          }
        };
        const timer = setInterval(poll, POLL_MS);
        poll();
        return () => {
          cancelled = true;
          clearInterval(timer);
        };
      }, [jobState, alive, loadStatus, loadVersions]);

      const logText = job && typeof job.log === 'string' ? job.log : '';

      React.useEffect(() => {
        const node = logRef.current;
        if (node) node.scrollTop = node.scrollHeight;
      }, [logText]);

      async function startInstall() {
        if (!selected || busy !== '' || jobState === 'running') return;
        setBusy('install');
        setActionError('');
        try {
          const data = await postJson(ROUTES.install, { version: selected });
          if (!alive.current) return;
          const next = data && data.job ? data.job : null;
          refreshedRef.current = false;
          setJob(next);
          if (next && next.state !== 'running') {
            loadStatus(true);
            loadVersions(true);
          }
        } catch (error) {
          if (!alive.current) return;
          setActionError(messageOf(error));
          loadStatus(true);
        } finally {
          if (alive.current) setBusy('');
        }
      }

      async function startUninstall() {
        if (busy !== '' || jobState === 'running') return;
        setBusy('uninstall');
        setActionError('');
        try {
          const data = await postJson(ROUTES.uninstall, {});
          if (!alive.current) return;
          if (data && data.status) setStatus(data.status);
          setStatusPhase('ready');
          setStatusError('');
          setJob(null);
          setConfirming(false);
          loadVersions(true);
        } catch (error) {
          if (!alive.current) return;
          setActionError(messageOf(error));
        } finally {
          if (alive.current) setBusy('');
        }
      }

      function handleSelectChange(event) {
        touchedRef.current = true;
        setSelected(event.target.value);
      }

      const installedVersion = status && status.pypaimon && status.pypaimon.version ? status.pypaimon.version : '';
      const ready = !!(status && status.ready);
      const python = status && status.python ? status.python : null;
      const venv = status && status.venv ? status.venv : null;
      const config = status && status.config ? status.config : null;
      const latest = versions && typeof versions.latest === 'string' ? versions.latest : '';
      const installedFromVersions = versions && typeof versions.installed === 'string' ? versions.installed : '';
      const options = versionOptions(versions, status);
      const running = jobState === 'running';
      const failed = jobState === 'failed';
      const succeeded = jobState === 'succeeded';
      const versionLabel = (value) => {
        const parts = [value];
        if (value === latest) parts.push(t('env.latestTag'));
        if (value === installedVersion || value === installedFromVersions) parts.push(t('env.installedTag'));
        return parts.join(' · ');
      };

      const sourceKey =
        python && (python.source === 'config' || python.source === 'path' || python.source === 'fallback')
          ? python.source
          : '';

      const facts = h(
        'dl',
        { className: 'pp-facts' },
        h('dt', null, t('env.python')),
        h(
          'dd',
          null,
          h(
            'span',
            { className: 'pp-mono', title: python && python.base ? python.base : '' },
            python && python.base ? python.base : t('env.pythonMissing'),
          ),
          python && python.version ? h('span', { className: 'pp-inline-tag' }, python.version) : null,
          sourceKey ? h('span', { className: 'pp-inline-tag' }, t('env.source.' + sourceKey)) : null,
        ),
        h('dt', null, t('env.venv')),
        h(
          'dd',
          null,
          venv && venv.path
            ? h('span', { className: 'pp-mono', title: venv.path }, venv.path)
            : h('span', null, t('env.venvMissing')),
          venv && venv.path && venv.exists === false ? h('span', { className: 'pp-inline-tag' }, t('env.venvMissing')) : null,
        ),
        h('dt', null, t('env.pypaimon')),
        h(
          'dd',
          null,
          installedVersion
            ? h('span', { className: 'pp-mono' }, installedVersion)
            : h('span', { className: 'pp-inline-tag' }, t('env.notInstalled')),
        ),
      );

      const callout =
        !installedVersion && !running
          ? h(
              'div',
              { className: 'pp-callout' },
              h(
                'span',
                { className: 'pp-callout__icon', 'aria-hidden': true },
                h(
                  'svg',
                  {
                    width: 15,
                    height: 15,
                    viewBox: '0 0 24 24',
                    fill: 'none',
                    stroke: 'currentColor',
                    strokeWidth: 1.8,
                    strokeLinecap: 'round',
                    strokeLinejoin: 'round',
                    focusable: false,
                  },
                  h('circle', { cx: 12, cy: 12, r: 9 }),
                  h('path', { d: 'M12 11v5' }),
                  h('path', { d: 'M12 7.6v.1' }),
                ),
              ),
              h(
                'div',
                null,
                h('p', { className: 'pp-callout__title' }, t('env.calloutTitle')),
                h('p', { className: 'pp-callout__body' }, t('env.calloutBody')),
              ),
            )
          : null;

      const controls = h(
        'div',
        { className: 'pp-controls' },
        h(
          'select',
          {
            className: 'pp-select',
            value: selected,
            disabled: running || busy !== '',
            'aria-label': t('env.chooseVersion'),
            onChange: handleSelectChange,
          },
          options.length === 0
            ? h('option', { value: '' }, versionsPhase === 'loading' ? t('env.loading') : t('env.noVersions'))
            : options.map((value) => h('option', { key: value, value: value }, versionLabel(value))),
        ),
        h(
          'button',
          {
            type: 'button',
            className: 'pp-button pp-button--primary',
            onClick: startInstall,
            disabled: !selected || running || busy !== '',
          },
          busy === 'install' || running ? t('env.installing') : t('env.install'),
        ),
        h(
          'button',
          {
            type: 'button',
            className: 'pp-button pp-button--danger',
            onClick: () => setConfirming(true),
            disabled: running || busy !== '' || !installedVersion,
          },
          busy === 'uninstall' ? t('env.uninstalling') : t('env.uninstall'),
        ),
        h(
          'button',
          {
            type: 'button',
            className: 'pp-button',
            onClick: () => loadVersions(true),
            disabled: running || busy !== '' || versionsPhase === 'loading',
          },
          t('env.refreshVersions'),
        ),
      );

      const confirmRow = confirming
        ? h(
            'div',
            { className: 'pp-confirm' },
            h('span', { className: 'pp-confirm__hint' }, t('env.confirmHint')),
            h(
              'button',
              {
                type: 'button',
                className: 'pp-button pp-button--danger',
                onClick: startUninstall,
                disabled: busy !== '' || running,
              },
              busy === 'uninstall' ? t('env.uninstalling') : t('env.confirmUninstall'),
            ),
            h(
              'button',
              { type: 'button', className: 'pp-button', onClick: () => setConfirming(false) },
              t('env.cancel'),
            ),
          )
        : null;

      const versionsNote = versions && versions.stale ? h('p', { className: 'pp-note' }, t('env.staleVersions')) : null;
      const versionsFailure =
        versionsError && versionsPhase !== 'loading' && !versions
          ? h(
              'div',
              { className: 'pp-error' },
              h('span', null, versionsError),
              h('button', { type: 'button', className: 'pp-button', onClick: () => loadVersions(true) }, t('env.retry')),
            )
          : null;

      const jobBlock =
        job && jobState !== 'idle'
          ? h(
              'div',
              { className: 'pp-job-block' },
              h(
                'div',
                {
                  className:
                    'pp-job' + (failed ? ' pp-job--failed' : succeeded ? ' pp-job--succeeded' : ''),
                },
                running ? h(Spinner, null) : h('span', { className: 'pp-job__dot', 'aria-hidden': true }),
                h(
                  'span',
                  null,
                  running
                    ? job.version
                      ? t('env.jobRunning', { version: job.version })
                      : t('env.jobRunningUnknown')
                    : succeeded
                      ? job.version
                        ? t('env.jobSucceeded', { version: job.version })
                        : t('env.jobSucceededUnknown')
                      : t('env.jobFailed') + (job.error ? ' ' + job.error : ''),
                ),
              ),
              h('div', { className: 'pp-log-head' }, t('env.logTitle')),
              h(
                'pre',
                { className: 'pp-log', ref: logRef },
                tailLines(logText, LOG_TAIL).join('\n') || t('env.logEmpty'),
              ),
            )
          : null;

      const configLine = config
        ? h(
            'p',
            { className: 'pp-config' },
            h(
              'span',
              { className: 'pp-config__item' },
              h('span', { className: 'pp-config__key' }, t('env.configDataDir')),
              h('span', { className: 'pp-mono', title: config.dataDir || '' }, config.dataDir || t('env.configUnset')),
            ),
            h(
              'span',
              { className: 'pp-config__item' },
              h('span', { className: 'pp-config__key' }, t('env.configWarehouse')),
              h(
                'span',
                { className: 'pp-mono', title: config.defaultWarehouse || '' },
                config.defaultWarehouse || t('env.configUnset'),
              ),
            ),
            h(
              'span',
              { className: 'pp-config__item' },
              h('span', { className: 'pp-config__key' }, t('env.configDatabase')),
              h('span', { className: 'pp-mono' }, config.defaultDatabase || t('env.configUnset')),
            ),
            h(
              'span',
              { className: 'pp-config__item' },
              h('span', { className: 'pp-config__key' }, t('env.configMaxRows')),
              h(
                'span',
                { className: 'pp-mono' },
                typeof config.maxRows === 'number' ? String(config.maxRows) : t('env.configUnset'),
              ),
            ),
          )
        : null;

      let content = null;
      if (statusPhase === 'error' && !status) {
        content = h(
          'div',
          { className: 'pp-error' },
          h('span', null, statusError || t('env.loadFailed')),
          h('button', { type: 'button', className: 'pp-button', onClick: () => loadStatus(false) }, t('env.retry')),
        );
      } else if (!status) {
        content = h('div', { className: 'pp-loading' }, h(Spinner, null), t('env.loading'));
      } else {
        content = h(
          React.Fragment,
          null,
          statusError
            ? h(
                'div',
                { className: 'pp-error' },
                h('span', null, statusError),
                h(
                  'button',
                  { type: 'button', className: 'pp-button', onClick: () => loadStatus(true) },
                  t('env.retry'),
                ),
              )
            : null,
          facts,
          callout,
          controls,
          confirmRow,
          versionsNote,
          versionsFailure,
          actionError
            ? h('div', { className: 'pp-error' }, h('span', null, t('env.actionFailed') + ' ' + actionError))
            : null,
          jobBlock,
          configLine,
        );
      }

      return h(
        'section',
        { className: 'pp-card' },
        h(
          'div',
          { className: 'pp-card-head' },
          h(
            'div',
            null,
            h('h2', { className: 'pp-card-title' }, t('env.title')),
            h('p', { className: 'pp-card-sub' }, t('env.subtitle')),
          ),
          h(
            'div',
            { className: 'pp-head-actions' },
            status
              ? h(
                  'span',
                  { className: 'pp-badge ' + (ready ? 'pp-badge--ready' : 'pp-badge--warn') },
                  h('span', { className: 'pp-badge__dot', 'aria-hidden': true }),
                  ready ? t('env.ready') : t('env.notReady'),
                )
              : null,
            h(
              'button',
              {
                type: 'button',
                className: 'pp-button',
                onClick: () => {
                  loadStatus(false);
                  loadVersions(true);
                },
                disabled: busy !== '' || running,
              },
              t('env.refresh'),
            ),
          ),
        ),
        content,
      );
    }

    /** Settings card for the default warehouse path used by the Paimon tools. */
    function WarehouseCard(props) {
      const t = props.t;
      const alive = useAlive();
      const [snapshot, setSnapshot] = React.useState(null);
      const [phase, setPhase] = React.useState('loading');
      const [loadError, setLoadError] = React.useState('');
      const [draft, setDraft] = React.useState('');
      const [saving, setSaving] = React.useState(false);
      const [saveError, setSaveError] = React.useState('');
      const [savedNotice, setSavedNotice] = React.useState(false);
      const inputId = 'paimon-warehouse-input';
      const hintId = 'paimon-warehouse-hint';
      const pathId = 'paimon-warehouse-effective';

      const load = React.useCallback(async () => {
        setPhase('loading');
        setLoadError('');
        try {
          const data = await requestJson(ROUTES.settings);
          if (!alive.current) return;
          setSnapshot(data);
          setDraft(typeof data.defaultWarehouse === 'string' ? data.defaultWarehouse : '');
          setPhase('ready');
          setSaveError('');
          setSavedNotice(false);
        } catch (error) {
          if (!alive.current) return;
          setLoadError(messageOf(error));
          setPhase('error');
        }
      }, [alive]);

      React.useEffect(() => {
        load();
      }, [load]);

      const source = snapshot && typeof snapshot.source === 'string' ? snapshot.source : '';
      const saved = snapshot ? snapshot.saved === true || source === 'settings' : false;
      const effective = snapshot && typeof snapshot.defaultWarehouse === 'string' ? snapshot.defaultWarehouse : '';
      const settingsPath = snapshot && typeof snapshot.settingsPath === 'string' ? snapshot.settingsPath : '';
      const draftValue = draft.trim();
      const ready = phase === 'ready' && snapshot !== null;
      const canSave = ready && !saving && draftValue !== '' && draftValue !== effective;

      async function persist(nextValue) {
        setSaving(true);
        setSaveError('');
        setSavedNotice(false);
        try {
          const data = await postJson(ROUTES.settings, { defaultWarehouse: nextValue });
          if (!alive.current) return;
          setSnapshot(data);
          setDraft(typeof data.defaultWarehouse === 'string' ? data.defaultWarehouse : '');
          setPhase('ready');
          if (nextValue !== null) setSavedNotice(true);
        } catch (error) {
          if (!alive.current) return;
          setSaveError(messageOf(error));
        } finally {
          if (alive.current) setSaving(false);
        }
      }

      function save() {
        if (!canSave) return;
        persist(draftValue);
      }

      function clear() {
        if (saving || !saved) return;
        persist(null);
      }

      function handleChange(event) {
        setDraft(event && event.target ? event.target.value : '');
        setSavedNotice(false);
        setSaveError('');
      }

      function handleKeyDown(event) {
        if (!event || event.key !== 'Enter') return;
        event.preventDefault();
        save();
      }

      const badge = snapshot
        ? h(
            'span',
            {
              className:
                'pp-badge ' +
                (source === 'settings'
                  ? 'pp-badge--ready'
                  : source === 'config'
                    ? 'pp-badge--warn'
                    : 'pp-badge--idle'),
            },
            h('span', { className: 'pp-badge__dot', 'aria-hidden': true }),
            source === 'settings'
              ? t('warehouse.sourceSettings')
              : source === 'config'
                ? t('warehouse.sourceConfig')
                : t('warehouse.unset'),
          )
        : null;

      const retry = h(
        'button',
        { type: 'button', className: 'pp-button', onClick: () => load() },
        t('warehouse.retry'),
      );

      const field = h(
        'div',
        { className: 'pp-field' },
        h('label', { className: 'pp-field-label', htmlFor: inputId }, t('warehouse.label')),
        h('input', {
          id: inputId,
          type: 'text',
          className: 'pp-input pp-input--mono',
          value: draft,
          placeholder: t('warehouse.placeholder'),
          spellCheck: false,
          autoComplete: 'off',
          'aria-describedby': hintId + ' ' + pathId,
          disabled: saving,
          onChange: handleChange,
          onKeyDown: handleKeyDown,
        }),
        h(
          'div',
          { className: 'pp-field-eff' },
          h('span', { className: 'pp-field-eff__label' }, t('warehouse.effective')),
          h('code', { className: 'pp-mono', id: pathId, title: effective }, effective || t('warehouse.unset')),
        ),
      );

      const actions = h(
        'div',
        { className: 'pp-button-row' },
        h(
          'button',
          {
            type: 'button',
            className: 'pp-button pp-button--primary',
            onClick: save,
            disabled: !canSave,
            'aria-busy': saving ? 'true' : undefined,
          },
          saving ? t('warehouse.saving') : t('warehouse.save'),
        ),
        saved
          ? h('button', { type: 'button', className: 'pp-button', onClick: clear, disabled: saving }, t('warehouse.clear'))
          : null,
      );

      const hint = h(
        'p',
        { className: 'pp-hint', id: hintId },
        t('warehouse.hint'),
        settingsPath ? ' ' : null,
        settingsPath ? h('code', { className: 'pp-mono', title: settingsPath }, settingsPath) : null,
      );

      let content = null;
      if (phase === 'error' && !snapshot) {
        content = h(
          'div',
          { className: 'pp-error' },
          h('span', { title: loadError || undefined }, t('warehouse.loadFailed')),
          retry,
        );
      } else if (!snapshot) {
        content = h('div', { className: 'pp-loading' }, h(Spinner, null), t('warehouse.loading'));
      } else {
        content = h(
          React.Fragment,
          null,
          loadError
            ? h(
                'div',
                { className: 'pp-error' },
                h('span', null, t('warehouse.loadFailed') + ' ' + loadError),
                retry,
              )
            : null,
          field,
          actions,
          saveError ? h('div', { className: 'pp-error' }, h('span', null, saveError)) : null,
          savedNotice
            ? h(
                'p',
                { className: 'pp-job pp-job--succeeded' },
                h('span', { className: 'pp-job__dot', 'aria-hidden': true }),
                t('warehouse.saved'),
              )
            : null,
          hint,
        );
      }

      return h(
        'section',
        { className: 'pp-card', 'aria-busy': saving ? 'true' : undefined },
        h(
          'div',
          { className: 'pp-card-head' },
          h(
            'div',
            null,
            h('h2', { className: 'pp-card-title' }, t('warehouse.title')),
            h('p', { className: 'pp-card-sub' }, t('warehouse.subtitle')),
          ),
          badge,
        ),
        content,
      );
    }

    function ToolHint(props) {
      const t = props.t;
      const tools = [
        { name: t('tools.paimonName'), description: t('tools.paimonDesc') },
        { name: t('tools.runtimeName'), description: t('tools.runtimeDesc') },
        { name: t('tools.docsName'), description: t('tools.docsDesc') },
      ];
      return h(
        'section',
        { className: 'pp-card' },
        h(
          'div',
          null,
          h('h2', { className: 'pp-card-title' }, t('tools.title')),
          h('p', { className: 'pp-card-sub' }, t('tools.intro')),
        ),
        h(
          'div',
          { className: 'pp-tools' },
          tools.map((tool) =>
            h(
              'div',
              { key: tool.name, className: 'pp-tool' },
              h('code', { className: 'pp-tool__name' }, tool.name),
              h('p', { className: 'pp-tool__desc' }, tool.description),
            ),
          ),
        ),
        h('p', { className: 'pp-hint' }, t('tools.hint')),
      );
    }

    /** Last-resort boundary so a renderer bug cannot take down Settings. */
    class PageBoundary extends React.Component {
      constructor(props) {
        super(props);
        this.state = { error: null };
        this.handleRetry = this.handleRetry.bind(this);
      }

      static getDerivedStateFromError(error) {
        return { error: error };
      }

      componentDidCatch() {
        // Swallowed on purpose: the fallback below is the visible report.
      }

      handleRetry() {
        this.setState({ error: null });
      }

      render() {
        if (this.state.error) {
          const t = this.props.t;
          return h(
            'section',
            { className: 'pp-card' },
            h('h2', { className: 'pp-card-title' }, t('crash.title')),
            h('p', { className: 'pp-card-sub' }, t('crash.body')),
            h(
              'div',
              { className: 'pp-actions-row' },
              h('button', { type: 'button', className: 'pp-button', onClick: this.handleRetry }, t('env.retry')),
            ),
          );
        }
        return this.props.children;
      }
    }

    return {
      inject: ['slots', 'locale'],
      apply(ctx) {
        ctx.effect(() => {
          const disposeEn = ctx.locale.register(NS, 'en', EN);
          const disposeZh = ctx.locale.register(NS, 'zh', ZH);
          return () => {
            disposeZh();
            disposeEn();
          };
        }, 'paimon-locale');

        const t = ctx.locale.bind(NS);

        function PaimonSettingsPage() {
          const [revision, setRevision] = React.useState(0);

          React.useEffect(
            () => ctx.locale.subscribe(() => setRevision((value) => value + 1)),
            [],
          );

          return h(
            'div',
            { className: 'pp-page' },
            h('style', { key: 'paimon-style' }, CSS),
            h(
              PageBoundary,
              { t: t },
              h(
                'header',
                { className: 'pp-header' },
                h('h1', { className: 'pp-title' }, t('title')),
                h('p', { className: 'pp-intro' }, t('intro')),
              ),
              h(EnvironmentCard, { t: t }),
              h(WarehouseCard, { t: t }),
              h('p', { className: 'pp-hint' }, t('settings.docsMoved')),
              h(ToolHint, { t: t }),
            ),
          );
        }

        /** Sidebar panel identity: the panellist entry id and the main-column key. */
        const PANEL_ID = 'paimon';

        /**
         * Sidebar panel glyph: the official Apache Paimon mark
         * (`docs/static/favicon_blue.svg` geometry), tinted with `currentColor` so it follows the
         * host's sidebar icon states in light and dark themes.
         */
        const PAIMON_MARK_PATHS = [
          'm307.34,46.55l-50.19,14.1c.47.94.92,1.89,1.36,2.84l48.83-16.94Z',
          'm62.72,170.47l-12.62,25.69H0l22.99,4.72c7.55,1.55,14.28,5.8,18.93,11.96l20.16-23.6c3.71-4.16,7.5-8.23,11.36-12.24-2.97-3.76-5.69-7.71-8.15-11.84-.86,1.74-1.72,3.51-2.56,5.31Z',
          'm105.58,111.28c-3.51-10.04-11.49-18.15-21.95-21.65l-12.74-4.26h80.4c19.85-7.47,43.6-13.02,72.56-17.39l19.6-3.48,13.7-3.85C239.25,24.7,202.14,0,159.25,0,98.89,0,49.95,48.94,49.95,109.3c0,20.41,5.6,39.51,15.34,55.85,11.13-22.5,23.81-40.04,40.29-53.88Z',
          'm232.35,72.57c-60.11,22.53-114.4,58.22-158.92,104.43,20.02,25.34,51.02,41.61,85.82,41.61,60.37,0,109.3-48.94,109.3-109.3,0-16.36-3.6-31.88-10.04-45.81l-26.17,9.08Z',
        ];

        function PaimonPanelIcon(props) {
          const edge = typeof props.size === 'number' && props.size > 0 ? props.size : 18;
          return h(
            'svg',
            {
              width: edge,
              height: edge,
              viewBox: '0 0 307.34 218.61',
              preserveAspectRatio: 'xMidYMid meet',
              fill: 'currentColor',
              'aria-hidden': 'true',
              focusable: 'false',
            },
            PAIMON_MARK_PATHS.map((pathData) => h('path', { key: 'mark-' + pathData.length, d: pathData })),
          );
        }

        /** Main-column page: the whole Apache Paimon documentation reader (live official site). */
        function PaimonDocsPanel() {
          const [revision, setRevision] = React.useState(0);

          React.useEffect(
            () => ctx.locale.subscribe(() => setRevision((value) => value + 1)),
            [],
          );

          return h(
            'div',
            { className: 'pp-panel-wrap' },
            h('style', { key: 'paimon-style' }, CSS),
            h(PageBoundary, { t: t }, h(DocsBrowser, { t: t, localeRev: revision })),
          );
        }

        ctx.slots.inject('settings.section', () =>
          ctx.slots.register(
            {
              name: 'settings.section',
              id: 'paimon',
              order: 25,
              label: () => t('nav'),
            },
            PaimonSettingsPage,
          ),
        );

        ctx.slots.inject('sidebar.panellist', () =>
          ctx.slots.register(
            {
              name: 'sidebar.panellist',
              id: PANEL_ID,
              order: 20,
              label: () => t('nav'),
            },
            PaimonPanelIcon,
          ),
        );

        ctx.slots.inject('main', () =>
          ctx.slots.register({ name: 'main', key: PANEL_ID }, PaimonDocsPanel),
        );
      },
    };
  },
});
