import type { GetStaticPaths, APIRoute } from 'astro'
import { bundle } from '../../bundles'
import { downloads, projectText } from '../../files'
import { hosts } from '../../site'

export const getStaticPaths = (() => [
  ...Object.entries(downloads).map(([file, path]) => ({ params: { file }, props: { path } })),
  ...hosts.map(host => ({ params: { file: 'jobloom-' + host + '.zip' }, props: { host } })),
]) satisfies GetStaticPaths

export const GET: APIRoute = ({ props }) => {
  if (props.host) {
    return new Response(new Uint8Array(bundle(props.host)), { headers: { 'Content-Type': 'application/zip' } })
  }
  const type = props.path.endsWith('.svg') ? 'image/svg+xml' :
    props.path.endsWith('.yaml') ? 'application/yaml' : 'text/plain'
  return new Response(projectText(props.path), { headers: { 'Content-Type': type + '; charset=utf-8' } })
}
