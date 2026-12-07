function y = nanmedian(x, dim)
% Added by NeuroContainers (2026-12-07) for GNU Octave compatibility with
% md-dmri: restores legacy MATLAB nanmedian() removed in octave-statistics >= 1.6.

if (nargin < 2 || isempty(dim))
    y = median(x, 'omitnan');
else
    y = median(x, dim, 'omitnan');
end
end
