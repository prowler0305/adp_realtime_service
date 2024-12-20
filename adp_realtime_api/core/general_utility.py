import copy
import logging
from collections import OrderedDict
from typing import Optional, Union, Any
from flask import current_app as baseline_service_app
from adp_baseline_api.core.detection_def_component import DetectionDefinitionUtility

handler = logging.StreamHandler()
# custom_format = "%(asctime)s: %(levelname)s %(module)s|%(funcName)s|%(lineno)d|%(detection_id)s|%(time_aggregation)s: %(message)s"


class GeneralUtility(object):
    def __init__(self, detection_def_comp: DetectionDefinitionUtility):
        self._detection_def_inst = detection_def_comp
        # self._key_seq = list(instance_data.keys())
        # for name, value in instance_data.items():
        #     setattr(self, name, self._wrap(value))

    # def _wrap(self, value: Union[Any, tuple, list, set, frozenset]) -> Union[Any, tuple, list, set, frozenset, dict, OrderedDict]:
    #     """
    #     Wrapper function used by the constructor to take a value or an iterable and recursively create each value as a
    #     :class:`Struct`
    #
    #     :param value: Any basic value or a supported iterable.
    #     :type [Any, tuple, list, set, frozenset]
    #     :return:
    #     """
    #     if isinstance(value, (tuple, list, set, frozenset)):
    #         return type(value)([self._wrap(v) for v in value])
    #     else:
    #         return dict(value) if isinstance(value, (dict, OrderedDict)) else value

    # @property
    # def log_key(self) -> str:
    #     rv = ""
    #     for seqkey in self.key_seq:
    #         if '.' in seqkey:
    #             tp = seqkey.split('.')
    #             rv+= f"{seqkey}={getattr(self,tp[0])[tp[1]]} "
    #         else:
    #             rv += f"{seqkey}={getattr(self,seqkey)} "
    #     return rv.capitalize().rstrip()

    # @property
    # def key_seq(self):
    #     return self._key_seq
    #
    # @key_seq.setter
    # def key_seq(self, value: list):
    #     newseq=list()
    #     if len(value) ==0:
    #         newseq = self.instance_data.keys()
    #     else:
    #         for seqkey in value:
    #             if seqkey in self.instance_data.keys():
    #                 newseq.append(seqkey)
    #             elif '.' in seqkey:
    #                 tp = seqkey.split('.')
    #                 if tp[0] in self.instance_data.keys() and tp[1] in getattr(self, tp[0]).keys():
    #                     newseq.append(seqkey)
    #     self._key_seq = newseq

    def __str__(self):
        object_str = f"{self.__class__.__name__}("
        list_o_attrs = list()
        for k, v in self.__dict__.items():
            if not k.startswith("_"):
                list_o_attrs.append(f"{k}={v}")
        return f"{object_str}{', '.join(list_o_attrs)})"
