import { expect, it } from 'vitest';
import { parseHdfsErasureCodingPoliciesXml } from '../src/hdfs/protocol/erasure-coding-policy-xml.js';

const xml = (schema, policies = '<policy><schema>rack</schema><cellsize>4096</cellsize></policy>') =>
  `<configuration><layoutversion>1</layoutversion><schemas>${schema}</schemas><policies>${policies}</policies></configuration>`;
const schema = '<schema id="rack"><codec>rs</codec><numDataUnits>3</numDataUnits><numParityUnits>2</numParityUnits></schema>';

it('reads full schema field names and CDATA options', () => {
  const input = xml(schema.replace('</schema>', '<options/><setting><![CDATA[fast]]></setting></schema>'));
  expect(parseHdfsErasureCodingPoliciesXml(input)).toEqual([
    { schema: { codecName: 'rs', dataUnits: 3, parityUnits: 2, options: { setting: 'fast' } }, cellSize: 4096 },
  ]);
});

it.each([
  [xml(schema + schema), /duplicate erasure coding schema/],
  [xml(schema.replace('<codec>rs</codec>', '')), /missing codec/],
  [xml(schema.replace('</schema>', '<k>4</k></schema>')), /Duplicate erasure coding schema field/],
  [xml(schema.replace('id="rack"', 'id=""')), /Invalid or duplicate/],
  [xml(schema, '<other/>'), /Unexpected erasure coding policy/],
  [xml(schema, '<policy><schema>rack</schema><cellsize>123</cellsize></policy>'), /Invalid erasure coding policy definition/],
  [xml(schema, '<policy><schema>rack</schema><cellsize>0</cellsize></policy>'), /Invalid cellsize/],
  [xml(schema).replace('<layoutversion>1</layoutversion>', ''), /Expected one layoutversion/],
  [xml(schema).replace('<codec>rs</codec>', '<codec><value>rs</value></codec>'), /Invalid codec value/],
  ['<other/>', /Expected a configuration/],
])('reports invalid policy configuration', (input, message) => {
  expect(() => parseHdfsErasureCodingPoliciesXml(input)).toThrow(message);
});
