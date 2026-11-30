"""Task-declared model and human channels, with separate durable audiences.

Task config names and modes are opaque to the framework. A manifest declares
their capture requirements; render-only state never belongs in either archive.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass, replace
import hashlib

from .harness import archive_value


@dataclass(frozen=True)
class Presentation:
    model_images: bool = False
    human: bool = False
    human_images: bool = False
    model_mode: str | None = None
    human_mode: str | None = None
    archive_model_images: bool = False
    temporal_channel: str | None = None
    temporal_capture_enabled: bool = False

    @property
    def graphics_required(self):
        return self.model_images or self.human_images or self.temporal_capture_enabled


def validate_presentation(spec):
    if (type(spec) is not dict or set(spec) != {'schema', 'model', 'human'}
            or spec['schema'] not in ('agentark.presentation/0.1', 'agentark.presentation/0.2')):
        raise ValueError('Invalid task presentation descriptor')
    keys = []
    for channel in ('model', 'human'):
        item = spec[channel]
        if type(item) is not dict or set(item) != {'config_key', 'default', 'modes'}:
            raise ValueError('Invalid presentation channel')
        key, modes = item['config_key'], item['modes']
        if (type(key) is not str or not key or len(key) > 128 or
                type(modes) is not dict or not 1 <= len(modes) <= 16):
            raise ValueError('Invalid presentation mode mapping')
        for mode, flags in modes.items():
            if (type(mode) is not str or not mode or len(mode) > 128 or
                    type(flags) is not dict or 'images' not in flags or set(flags) - ({'images', 'archive_images', 'temporal_channel'} if spec['schema'] == 'agentark.presentation/0.2' else {'images', 'archive_images'}) or
                    type(flags['images']) is not bool):
                raise ValueError('Invalid presentation capture requirement')
            if 'temporal_channel' in flags:
                from .temporal import _identifier
                if channel != 'model' or flags['images'] is not True:
                    raise ValueError('Temporal presentation requires model images')
                _identifier(flags['temporal_channel'])
            if 'archive_images' in flags and (channel != 'model' or type(flags['archive_images']) is not bool
                    or (flags['archive_images'] and not flags['images'])):
                raise ValueError('Invalid model archive capture requirement')
        if type(item['default']) is not str or item['default'] not in modes:
            raise ValueError('Invalid presentation default')
        keys.append(key)
    if len(set(keys)) != len(keys):
        raise ValueError('Presentation channels require independent config keys')
    return spec


def resolve_presentation(manifest, task_config=None, *, images=False):
    if type(images) is not bool or (task_config is not None and type(task_config) is not dict):
        raise ValueError('Invalid presentation configuration')
    spec = manifest.get('presentation')
    if spec is None:
        # An explicit empty legacy camera list is a declared absence, not an
        # invitation to invent final images. Missing legacy metadata remains
        # backward compatible; explicit presentation/temporal channels govern
        # their own capabilities. Never silently downgrade requested images.
        if images and manifest.get('cameras') == [] and 'temporal_capture' not in manifest:
            raise ValueError('Legacy task declares no cameras; model images require a declared visual channel')
        return Presentation(model_images=images, temporal_capture_enabled='temporal_capture' in manifest)
    validate_presentation(spec)
    for flags in spec['model']['modes'].values():
        if 'temporal_channel' in flags and flags['temporal_channel'] != manifest.get('temporal_capture', {}).get('channel'):
            raise ValueError('Presentation temporal channel is undeclared')
    selected, capture = {}, {}
    for channel in ('model', 'human'):
        item = spec[channel]
        mode = (task_config or {}).get(item['config_key'], item['default'])
        if type(mode) is not str or mode not in item['modes']:
            raise ValueError('Invalid task presentation mode: ' + item['config_key'])
        selected[channel], capture[channel] = mode, item['modes'][mode]['images']
    flags = spec['model']['modes'][selected['model']]
    return Presentation(capture['model'], True, capture['human'], selected['model'], selected['human'],
                        flags.get('archive_images', flags['images']), flags.get('temporal_channel'),
                        'temporal_capture' in manifest)


class HumanCaptureArchive:
    """Explicitly selected human bindings; NEVER supplied to a harness or tools.

    Uses ordinary immutable files/media, not a task-specific viewer adapter.
    Publication failure propagates before inference/action/feedback ACK.
    """
    def __init__(self, workspaces, scopes, *, manifest=None):
        if not workspaces or set(workspaces) != set(scopes):
            raise ValueError('Exact nonempty human workspace/scope roster required')
        if manifest is not None:
            from .human_render_context import validate_descriptor
            validate_descriptor(manifest)
        self.manifest = copy.deepcopy(manifest)
        self.workspaces, self.scopes = dict(workspaces), dict(scopes)
        self.counts = {agent: 0 for agent in workspaces}
        for agent, scope in scopes.items():
            if scope.agent_id != agent:
                raise ValueError('Wrong human capture owner')

    def __call__(self, observation):
        agent = observation['agent']
        from .human_render_context import validate_capture
        human = validate_capture(observation, manifest=self.manifest,
                                 human_requested=True, agent=agent)
        if human is None and observation.get('human_unchanged') is True and agent in self.workspaces:
            return None
        if (agent not in self.workspaces or type(human) is not dict or
                set(human) not in ({'observation', 'images', 'tick'}, {'observation', 'images', 'tick', 'context'}) or
                type(human['observation']) is not dict or type(human['images']) is not dict or
                human['tick'] != observation['tick']):
            raise ValueError('Invalid or missing human capture channel')
        self.counts[agent] += 1
        event = {'channel': 'human', 'capture_tick': human['tick'],
                 'observation': copy.deepcopy(human['observation']),
                 'feedback': copy.deepcopy(observation.get('feedback', [])),
                 'terminated': observation['terminated'], 'truncated': observation['truncated'],
                 'reason': observation['reason'],
                 'decision_digest': hashlib.sha256(observation['decision'].encode()).hexdigest()}
        if 'context' in human:
            event['context'] = copy.deepcopy(human['context'])
        scope = replace(self.scopes[agent], source='human_capture',
                        decision_id=f'capture-{self.counts[agent]:08d}')
        return archive_value(self.workspaces[agent], scope, 'event', event, images=human['images'])
