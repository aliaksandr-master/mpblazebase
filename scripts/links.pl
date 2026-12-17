#!/usr/bin/env perl
# Check repository-local inline Markdown links, including untracked documentation.
use strict;
use warnings;
use File::Basename qw(dirname);
use File::Spec;

sub local_path {
    my ($path) = @_;
    my @parts;
    for (split m{/}, $path) {
        next if $_ eq '.';
        return if /^(?:\.env|dotenv|$)|\.pem$/;
        if ($_ eq '..') {
            return unless @parts;
            pop @parts;
        } else {
            push @parts, $_;
            return if -l join('/', @parts);
        }
    }
    return @parts ? join('/', @parts) : '.';
}

sub contents {
    my ($file) = @_;
    open my $in, '<', $file or die "$file: $!\n";
    local $/;
    return <$in> // '';
}

sub headings {
    my ($file) = @_;
    my %ids;
    for my $line (split /\n/, contents($file)) {
        next unless $line =~ /^#+\s+(.+?)\s*$/;
        my $slug = lc $1;
        $slug =~ s/[^a-z0-9 _-]//g;
        $slug =~ tr/ /-/;
        $ids{$slug} = 1;
    }
    return \%ids;
}

open my $paths, '-|', 'git', 'ls-files', '-co', '--exclude-standard', '-z', '--', '*.md'
    or die "git ls-files: $!\n";
local $/ = "\0";
my ($total, $errors) = (0, 0);
my %anchors;
while (my $file = <$paths>) {
    chomp $file;
    next unless defined local_path($file) && -f $file;
    my $text = contents($file);
    $text =~ s/^\x60{3}.*?^\x60{3}\s*$//gms;
    while ($text =~ /\]\(([^\s()]+)\)/g) {
        my $link = $1;
        next if $link =~ m{^(?:[a-z]+:|//)}i;
        my ($path, $fragment) = split /#/, $link, 2;
        my $dest = local_path(length($path) ? File::Spec->catfile(dirname($file), $path) : $file);
        ++$total;
        if (defined $dest && (-f $dest || -d $dest)) {
            next unless $fragment;
            next if -f $dest && ($anchors{$dest} //= headings($dest))->{$fragment};
        }
        warn "$file: unresolved link $link\n";
        ++$errors;
    }
}
close $paths or die "git ls-files failed\n";
print "$total local links, $errors broken\n";
exit($errors ? 1 : 0);
